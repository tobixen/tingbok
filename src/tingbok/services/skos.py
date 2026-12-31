"""SKOS lookup service — wraps upstream AGROVOC, DBpedia, Wikidata sources.

Cache format is compatible with inventory-md's skos.py cache so that the
/var/cache/tingbok/skos/ directory can be pre-seeded from an existing
inventory-md SKOS cache.

Label lookups (label -> concept) are cached in a ``lookup/`` directory beside
``skos/``, which keeps what was fetched per URI: labels, descriptions and type
checks.  The service moves lookups from ``skos/``, where they used to be, at startup.
"""

import hashlib
import json
import logging
import os
import re
import shutil
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import niquests

from tingbok.fileutil import write_atomically
from tingbok.sources import uri_to_source as _registry_uri_to_source
from tingbok.text import number_variations

logger = logging.getLogger(__name__)


class UpstreamError(Exception):
    """Raised when an upstream source returns a transient error.

    Raised by :func:`lookup_concept` and by the description fetchers.

    The result must not be cached as a not-found entry.
    """


def _parse_json(response: niquests.Response, context: str = "") -> dict | None:
    """Parse a JSON response, returning None on empty or malformed bodies."""
    try:
        return response.json()
    except ValueError as e:
        logger.debug("Non-JSON response%s: %s", f" for {context}" if context else "", e)
        return None


#: SKOS lookups are cached for 60 days.  inventory-md's client-side vocabulary
#: cache is kept at the same figure deliberately (its ``_LOOKUP_CACHE_TTL_DAYS``);
#: the two used to be 60 and 7 while this comment claimed they matched.
CACHE_TTL_SECONDS = 60 * 60 * 24 * 60  # 60 days
TRANSIENT_TTL_SECONDS = 60 * 60 * 4  # 4 hours — short TTL for transient failures
#: Ceiling for the background refresh's sleep after consecutive failures.
_REFRESH_BACKOFF_MAX = 600.0
#: Ceiling for how long one entry waits after repeated failed refreshes.
_REFRESH_RETRY_MAX = 30 * 86400


def _refresh_backoff(consecutive_failures: int) -> float:
    """Loop sleep after *consecutive_failures* failed refreshes in a row.

    The exponent is capped: ``2.0 ** 1024`` raises OverflowError, and that
    would end the background task for good.
    """
    return min(_REFRESH_BACKOFF_MAX, 2.0 ** min(consecutive_failures, 20))


DEFAULT_TIMEOUT = 10.0

#: Timestamp (epoch seconds) of the next scheduled cache refresh; ``None`` until the loop starts.
_next_refresh_at: float | None = None

#: Minimum similarity (0–100) for an unmatched DBpedia/Wikidata fallback result to be accepted.
_LOOKUP_SIMILARITY_THRESHOLD = 60

_HTML_TAG_RE = re.compile(r"<[^>]+>")


def _strip_html(text: str) -> str:
    """Strip HTML tags from *text* (e.g. DBpedia highlight markup ``<b>word</b>``)."""
    return _HTML_TAG_RE.sub("", text).strip()


def _label_similarity(a: str, b: str) -> float:
    """Return 0–100 similarity score between two lowercased labels.

    Uses rapidfuzz when available; falls back to exact-match (100) or 0.

    *a* is the query and *b* the candidate.  A candidate that ends with the
    query's words and has more in front ("Free agent", "English Heritage"
    for "agent", "heritage") is a narrower sense or a proper name, never the
    query itself: 0, where rapidfuzz's token-set ratio says 100.
    """
    a, b = a.lower().strip(), b.lower().strip()
    if a == b:
        return 100.0
    a_words, b_words = a.split(), b.split()
    if len(b_words) > len(a_words) and b_words[-len(a_words) :] == a_words:
        return 0.0
    try:
        from rapidfuzz import fuzz  # noqa: PLC0415

        return fuzz.token_set_ratio(a, b)
    except ImportError:
        return 0.0


def _is_dbpedia_list_uri(uri: str) -> bool:
    """Return True if *uri* is a DBpedia 'List of …' article (not a real concept)."""
    local = uri.rsplit("/", 1)[-1]
    return local.startswith("List_of_") or local.startswith("Lists_of_")


def _is_dbpedia_disambiguation_uri(uri: str) -> bool:
    """Return True if *uri* is a DBpedia disambiguation page.

    Detects the common ``_(disambiguation)`` suffix used by DBpedia for
    pages where the unqualified title is ambiguous.
    """
    local = uri.rsplit("/", 1)[-1]
    return "_(disambiguation)" in local


def is_junk_uri(uri: str) -> bool:
    """Return True if *uri* is a known non-concept by URI pattern alone.

    Covers DBpedia list articles (``List_of_*``, ``Lists_of_*``) and
    disambiguation pages (``*_(disambiguation)*``).  No network calls are made.

    This is the authoritative, upgradeable definition — the cleanup script
    and internal cache-eviction code both call this function.
    """
    return _is_dbpedia_list_uri(uri) or _is_dbpedia_disambiguation_uri(uri)


#: RDF type URIs that identify DBpedia results as persons or geographical places.
#: Results containing any of these types are silently rejected — they are never
#: useful as product/category concepts.
_DBPEDIA_BLOCKED_TYPES: frozenset[str] = frozenset(
    {
        # Persons
        "http://dbpedia.org/ontology/Person",
        "http://xmlns.com/foaf/0.1/Person",
        "http://schema.org/Person",
        # Populated geographical places (cities, countries, districts …)
        "http://dbpedia.org/ontology/PopulatedPlace",
        "http://schema.org/Country",
        "http://schema.org/City",
        "http://schema.org/AdministrativeArea",
        # Natural geographical features (rivers, mountains, islands …)
        "http://dbpedia.org/ontology/NaturalPlace",
        # Wikimedia meta-pages (mirrors Wikidata Q4167410 / Q4167836 / Q13406463)
        "http://dbpedia.org/ontology/DisambiguationPage",
    }
)


def _is_dbpedia_non_concept(doc: dict) -> bool:
    """Return True if a DBpedia Lookup result doc should be excluded.

    Checks the ``type`` list for person or geographical-place RDF types.
    """
    types = doc.get("type") or []
    if isinstance(types, str):
        types = [types]
    return bool(set(types) & _DBPEDIA_BLOCKED_TYPES)


#: DBpedia properties that mark a resource as a place or a building, whatever
#: its rdf:type says — the Lookup API returns some such resources with no type
#: at all (Teddy_Stadium for "teddy").  The DBpedia counterpart of Wikidata's
#: P625 check: nothing in a household inventory has coordinates or tenants.
_DBPEDIA_BLOCKED_PROPERTIES: frozenset[str] = frozenset(
    {
        "http://www.w3.org/2003/01/geo/wgs84_pos#lat",
        "http://www.w3.org/2003/01/geo/wgs84_pos#long",
        "http://www.w3.org/2003/01/geo/wgs84_pos#geometry",
        "http://www.georss.org/georss/point",
        "http://dbpedia.org/ontology/tenant",
        "http://dbpedia.org/property/tenants",
        "http://dbpedia.org/ontology/buildingStartDate",
    }
)

_RDF_TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"


def _is_dbpedia_non_concept_resource(resource_data: dict) -> bool:
    """Return True if a DBpedia data-endpoint resource entry should be excluded.

    Rejects blocked rdf:types (as :func:`_is_dbpedia_non_concept` does for
    Lookup results) and any of :data:`_DBPEDIA_BLOCKED_PROPERTIES`.
    """
    types = {e["value"] for e in resource_data.get(_RDF_TYPE, []) if isinstance(e, dict) and e.get("type") == "uri"}
    return bool(types & _DBPEDIA_BLOCKED_TYPES) or not _DBPEDIA_BLOCKED_PROPERTIES.isdisjoint(resource_data)


#: Wikidata QIDs (P31 "instance of" values) that identify non-concept entities
#: (persons, geographic places, disambiguation/list pages).
_WIKIDATA_BLOCKED_P31: frozenset[str] = frozenset(
    {
        # Persons
        "Q5",  # human
        "Q15632617",  # fictional human
        # Wikimedia meta-pages
        "Q4167410",  # Wikimedia disambiguation page
        "Q4167836",  # Wikimedia category page
        "Q13406463",  # Wikimedia list article
        # Geographical places (populated)
        "Q6256",  # country
        "Q515",  # city
        "Q3957",  # town
        "Q532",  # village
        "Q1549591",  # big city
        "Q7930989",  # city/town
        "Q1093829",  # city of the United States
        # Human names — all are subclasses of Q10856962 (anthroponym); listed here
        # as a fast-path so the ancestor check below can avoid an API call for these
        # common cases.
        "Q101352",  # family name / surname
        "Q202444",  # given name (forename)
        "Q12308941",  # male given name
        "Q11879590",  # female given name
        "Q3409032",  # unisex given name
        # Geographical places (natural)
        "Q23442",  # island
        "Q8502",  # mountain
        "Q4022",  # river
        "Q23397",  # lake
        "Q82794",  # geographic region
        "Q35145743",  # natural geographic object
        # Creative works / titles — a *specific* film, book, album, etc. is a title,
        # never a useful product/category concept.  (The general class — e.g. the
        # concept "film" Q11424 itself — is unaffected: its own P31 is a metaclass,
        # not "film", so blocking P31=film only rejects individual films.)
        # These are the common direct types; rarer subclasses are caught one level
        # deeper via the creative-work ancestors in _WIKIDATA_BLOCKED_P31_ANCESTORS.
        # Films / audiovisual works
        "Q11424",  # film
        "Q24869",  # feature film
        "Q202866",  # animated film
        "Q506240",  # television film
        "Q5398426",  # television series
        "Q1259759",  # miniseries
        "Q21191270",  # television series episode
        "Q15416",  # television program
        "Q7889",  # video game
        # Written works
        "Q571",  # book
        "Q7725634",  # literary work
        "Q47461344",  # written work
        "Q8261",  # novel
        "Q49084",  # short story
        "Q25379",  # play (drama)
        "Q1004",  # comics
        "Q3331189",  # version, edition, or translation
        "Q13442814",  # scholarly article
        # Musical works
        "Q482994",  # album
        "Q7366",  # song
        "Q134556",  # single
        "Q105543609",  # musical work/composition
        # Visual art
        "Q3305213",  # painting
    }
)


# ---------------------------------------------------------------------------
# Wikidata: one gate for every request, so a 429 is honoured everywhere
# ---------------------------------------------------------------------------

_WIKIDATA_HEADERS = {"User-Agent": "tingbok/0.1 (SKOS lookup service; https://github.com/tobixen/tingbok)"}
#: Cooldown after a 429 without a usable Retry-After, and the ceiling for one.
_WIKIDATA_DEFAULT_COOLDOWN = 60.0
_WIKIDATA_MAX_COOLDOWN = 3600.0
_wikidata_blocked_until = 0.0


class WikidataRateLimited(niquests.exceptions.RequestException):
    """Wikidata answered 429, or we are still inside the cooldown it asked for.

    A :class:`~niquests.exceptions.RequestException` but deliberately not an
    ``HTTPError``: several callers treat an HTTP error as a definitive answer
    and cache it as empty, which for a 429 would poison the cache.  Callers
    treat a plain ``RequestException`` as transient and must not cache it.
    """


def _wikidata_get(url: str, *, params: dict | None = None, headers: dict | None = None) -> niquests.Response:
    """GET from Wikidata, honouring any cooldown a previous 429 asked for."""
    global _wikidata_blocked_until  # noqa: PLW0603
    remaining = _wikidata_blocked_until - time.time()
    if remaining > 0:
        raise WikidataRateLimited(f"Wikidata rate limit: cooling down for another {remaining:.0f}s")
    with niquests.Session() as session:
        response = session.get(url, params=params, headers=headers or _WIKIDATA_HEADERS, timeout=DEFAULT_TIMEOUT)
    if response.status_code == 429:  # noqa: PLR2004
        try:
            cooldown = float(response.headers.get("Retry-After", ""))
        except ValueError:
            cooldown = _WIKIDATA_DEFAULT_COOLDOWN
        cooldown = min(max(cooldown, 1.0), _WIKIDATA_MAX_COOLDOWN)
        _wikidata_blocked_until = time.time() + cooldown
        logger.warning("Wikidata answered 429; pausing Wikidata requests for %.0fs", cooldown)
        raise WikidataRateLimited(f"Wikidata rate limit (429), retry after {cooldown:.0f}s")
    response.raise_for_status()
    return response


def _is_wikidata_non_concept(entity: dict) -> bool:
    """Return True if a Wikidata entity should be excluded from source lookups.

    Checks:
    * P31 (instance of) — rejects entities whose type is in _WIKIDATA_BLOCKED_P31.
    * P625 (coordinate location) — rejects geographic entities that have
      explicit map coordinates (almost always populated places or natural features).
    """
    claims = entity.get("claims") or {}
    # P625: coordinate location — geographic entities
    if "P625" in claims:
        return True
    # P31: instance of — check each value's QID
    for claim in claims.get("P31", []):
        mainsnak = claim.get("mainsnak", {})
        if mainsnak.get("snaktype") == "value":
            qid = mainsnak.get("datavalue", {}).get("value", {}).get("id", "")
            if qid in _WIKIDATA_BLOCKED_P31:
                return True
    return False


#: P31 ancestor QIDs whose *entire subclass/instance tree* should be treated as non-concepts.
#: An entity is rejected when any of its P31 values has one of these in its P279 (subclass-of)
#: chain (via :func:`_batch_fetch_p279`) OR in its P31 (instance-of) chain
#: (via :func:`_batch_fetch_p31`), both checked one level deep.
_WIKIDATA_BLOCKED_P31_ANCESTORS: frozenset[str] = frozenset(
    {
        "Q10856962",  # anthroponym — covers all human name classes not in the fast-path list above
        # Sociological concept: blocks political/administrative entities that reach here via
        # the P31-of-P31 chain (e.g. sovereign state Q7275 → P31 → social structure Q211606
        # → P31 → sociological concept Q33104129).
        "Q33104129",  # sociological concept
        # Creative works — catches title-bearing entities whose specific P31 type is not in
        # the _WIKIDATA_BLOCKED_P31 fast-path list but is a subclass of one of these.
        # E.g. film Q11424 → P279 → audiovisual work Q2431196; book Q571 → P279 → written
        # work Q47461344 / creative work Q17537576.
        "Q17537576",  # creative work
        "Q2431196",  # audiovisual work
        "Q47461344",  # written work
        "Q7725634",  # literary work
        "Q838948",  # work of art
    }
)


def _extract_p31_qids(entity: dict) -> list[str]:
    """Return the list of QIDs from an entity's P31 (instance-of) claims."""
    qids: list[str] = []
    for claim in (entity.get("claims") or {}).get("P31", []):
        ms = claim.get("mainsnak", {})
        if ms.get("snaktype") == "value":
            q = ms.get("datavalue", {}).get("value", {}).get("id", "")
            if q:
                qids.append(q)
    return qids


def _batch_fetch_p279(qids: list[str], headers: dict | None = None) -> frozenset[str] | None:
    """Batch-fetch P279 (subclass-of) values for *qids* from the Wikibase Action API.

    Returns the union of all P279 target QIDs found, or ``None`` on a network
    error: an empty set would read as "not blocked" and get cached as such.
    """
    if not qids:
        return frozenset()
    if headers is None:
        headers = _WIKIDATA_HEADERS
    url = "https://www.wikidata.org/w/api.php"
    params: dict = {
        "action": "wbgetentities",
        "ids": "|".join(qids[:50]),  # API limit is 50 IDs per request
        "props": "claims",
        "format": "json",
    }
    try:
        response = _wikidata_get(url, params=params, headers=headers)
    except niquests.exceptions.RequestException as e:
        logger.debug("P279 batch fetch failed for %s: %s", qids, e)
        return None
    data = _parse_json(response, str(qids))
    if data is None:
        return frozenset()
    result: set[str] = set()
    for qid in qids:
        ent = (data.get("entities") or {}).get(qid, {})
        for claim in (ent.get("claims") or {}).get("P279", []):
            ms = claim.get("mainsnak", {})
            if ms.get("snaktype") == "value":
                parent = ms.get("datavalue", {}).get("value", {}).get("id", "")
                if parent:
                    result.add(parent)
    return frozenset(result)


def _batch_fetch_p31(qids: list[str], headers: dict | None = None) -> frozenset[str] | None:
    """Batch-fetch P31 (instance-of) values for *qids* from the Wikibase Action API.

    Returns the union of all P31 target QIDs found, or ``None`` on a network
    error: an empty set would read as "not blocked" and get cached as such.
    """
    if not qids:
        return frozenset()
    if headers is None:
        headers = _WIKIDATA_HEADERS
    url = "https://www.wikidata.org/w/api.php"
    params: dict = {
        "action": "wbgetentities",
        "ids": "|".join(qids[:50]),
        "props": "claims",
        "format": "json",
    }
    try:
        response = _wikidata_get(url, params=params, headers=headers)
    except niquests.exceptions.RequestException as e:
        logger.debug("P31 batch fetch failed for %s: %s", qids, e)
        return None
    data = _parse_json(response, str(qids))
    if data is None:
        return frozenset()
    result: set[str] = set()
    for qid in qids:
        ent = (data.get("entities") or {}).get(qid, {})
        for claim in (ent.get("claims") or {}).get("P31", []):
            ms = claim.get("mainsnak", {})
            if ms.get("snaktype") == "value":
                parent = ms.get("datavalue", {}).get("value", {}).get("id", "")
                if parent:
                    result.add(parent)
    return frozenset(result)


_REST_ENDPOINTS: dict[str, str] = {
    "agrovoc": "https://agrovoc.fao.org/browse/rest/v1",
    "dbpedia": "https://lookup.dbpedia.org/api",
    "wikidata": "https://www.wikidata.org",
}

# ---------------------------------------------------------------------------
# Root mapping — synchronised with inventory-md AGROVOC_ROOT_MAPPING
# ---------------------------------------------------------------------------

AGROVOC_ROOT_MAPPING: dict[str, str] = {
    # Products hierarchy → Food
    "products": "food",
    "plant products": "food",
    "animal products": "food",
    "processed products": "food",
    "aquatic products": "food",
    # Keep others as-is but with better labels
    "equipment": "tools",
    "materials": "materials",
    "chemicals": "chemicals",
    "organisms": "organisms",
}

#: Per-source root mapping table.  Add entries for other sources as needed.
ROOT_MAPPING: dict[str, dict[str, str]] = {
    "agrovoc": AGROVOC_ROOT_MAPPING,
    "dbpedia": {},
    "wikidata": {},
}

#: Labels that indicate a hierarchy branch has wandered into abstract
#: Wikipedia/DBpedia meta-categories unrelated to any product taxonomy.
#: When encountered as a broader concept, the branch is silently discarded.
_HIERARCHY_DEAD_ENDS: frozenset[str] = frozenset(
    {
        # Abstract philosophy / ontology
        "property",
        "physical property",
        "chemical property",
        "mathematical property",
        "abstract object",
        "abstraction",
        "concept",
        # Mathematics / physics
        "quantity",
        "physical quantity",
        "scalar",
        "scalar quantity",
        "vector",
        "tensor",
        "ratio",
        "value",
        "number",
        "multilinear map",
        "individual quantity",
        # Arts meta-categories
        "elements of music",
        "elements of art",
        # Wikipedia structural categories
        "categories",
        "main topic classifications",
        # BFO (Basic Formal Ontology) and Wikidata top-level ontology terms.
        # These appear when Wikidata's formal ontology chain is traversed upward
        # from concrete food/product concepts via ingredient → component → … → entity.
        "entity",
        "abstract entity",
        "object",
        "individual item",
        "concrete object",
        "physical object",
        "perceptible physical object",
        "material entity",
        "independent continuant",
        # NOTE: Wikidata Q103940464 "continuant" is a *phonological* concept (a type of
        # consonant), not the BFO continuant.  Its broader chain is:
        #   continuant → phone → linguistic unit → unit → abstract entity → entity
        # This causes the full linguistics subtree to leak into food product paths.
        "continuant",
        # Linguistics terms — wrong domain entirely, caused by the above label collision.
        "phone",
        "linguistic unit",
        "emic unit",
        "constituent",
        # Generic structural terms too abstract for any product taxonomy
        "part",
        "component",
        "substance",
        "material",
        # Physics / chemistry meta-terms
        "matter",
        "common matter",
        "baryonic matter",
        "ordinary matter",
        "chemical entity",
        "chemical substance",
        # Measurement / mathematical meta-terms
        "unit",
        "unit of measurement",
        "measure",
        "time interval",
        "interval",
        "domain",
        # Abstract result/output chains — all eventually reach "entity"
        "result",
        "output",
        "natural object",
        "natural physical object",
        "natural material",
        "biological material",
        "organic matter",
        "biodegradable material",
    }
) | frozenset(
    # Wikidata upper-ontology classes a real inventory got back as top-level
    # categories, with nothing an inventory uses above them.  Cutting one
    # makes the class just below it the root where nothing else holds that
    # up; when that is no category either, cut it too.  To find the next
    # ones, run scripts/root_candidates.py on the inventory's vocabulary.json
    # and add the labels of what it lists that no inventory files things under.
    {
        "product",
        "artificial object",
        "heritage",
        "specialized object",
        "particular",
        "collective entity",
        "non-conscious thing",
        "movable property",
        "agent",
        "representation",
        "natural geographic object",
        # The classes just below those
        "appurtenance",
        "artificial physical object",
        "material artifact",
        "cultural artifact",
        "information object",
        "cultural heritage",
        "collective agent",
        "person or organization",
        "group or class of physical objects",
        "group or class of beings",
        "endurant",
        "perdurant",
        "independent entity",
        "semi-abstract entity or generically dependent continuant",
        "manufactured good",
        "manufactured product",
        "final product",
        "goods and services",
        # The next layer: what surfaced as a root once the ones above were cut
        "corporate body",
        "organization",
        "governing body",
        "endurant (dolce)",
        "physical endurant",
        "integral entity",
        "unitary integral entity",
        "physical object with unity",
        "non agentive physical object",
        "inanimate object",
        "geological body",
        "geological structure",
        "stratigraphic unit",
        "lithostratigraphic unit",
        "group",
        "group of physical objects",
        "group of living things",
        "group of persons",
        "group of humans",
        "group of beings",
        "group or class of living things",
        "group or class of people",
        "group or class of humans",
        "persistent entity",
        "narrative scope",
        "physical entity",
        "system",
        "social system",
        "complex system",
        "work",
        "intellectual work",
        "creative work",
        "recreative work",
        "collection",
        "object aggregate",
    }
)


# ---------------------------------------------------------------------------
# Cache utilities (format-compatible with inventory-md skos.py)
# ---------------------------------------------------------------------------


def _get_cache_path(cache_dir: Path, key: str) -> Path:
    """Return the cache file path for a lookup key."""
    key_hash = hashlib.sha256(key.encode()).hexdigest()[:16]
    safe_key = "".join(c if c.isalnum() else "_" for c in key[:50])
    return cache_dir / f"{safe_key}_{key_hash}.json"


#: Directories already warned about as not writable.
_unwritable_warned: set[Path] = set()


def _can_write(directory: Path) -> bool:
    """Return whether cache files in *directory* can be replaced, warning once when not."""
    if os.access(directory, os.W_OK | os.X_OK):
        _unwritable_warned.discard(directory)
        return True
    if directory not in _unwritable_warned:
        _unwritable_warned.add(directory)
        logger.warning("Cannot write to the cache directory %s; its entries are not refreshed", directory)
    return False


def lookup_cache_dir(cache_dir: Path) -> Path:
    """Return where label lookups are cached: ``lookup/`` beside a ``skos/`` *cache_dir*.

    That is *cache_dir* itself until the service has made ``lookup/`` (see
    :func:`move_lookups`), and when only *cache_dir* can be written: nothing
    would be cached otherwise, and every lookup would go upstream.  A
    directory with any other name is a cache of its own and holds everything.
    """
    if cache_dir.name != "skos":
        return cache_dir
    lookup_dir = cache_dir.with_name("lookup")
    if not os.access(lookup_dir, os.R_OK | os.X_OK):
        return cache_dir
    return lookup_dir if not os.access(cache_dir, os.W_OK) or _can_write(lookup_dir) else cache_dir


def cache_files(cache_dir: Path) -> Iterator[Path]:
    """Yield the cache files in use: label lookups from the lookup cache, the rest from *cache_dir*."""
    lookup_dir = lookup_cache_dir(cache_dir)
    yield from lookup_dir.glob("*.json")
    if lookup_dir != cache_dir:
        for path in cache_dir.glob("*.json"):
            if path.name != "_not_found.json" and not path.name.startswith("concept_"):
                yield path


def _read_json(path: Path) -> dict:
    """Return the JSON object in *path*, empty when it is missing or unreadable."""
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (ValueError, OSError) as e:
        logger.debug("Cache read failed for %s: %s", path, e)
        return {}


def move_lookups(cache_dir: Path) -> None:
    """Move the label lookups older releases left in ``skos/`` to ``lookup/``, creating it.

    For the service to run at startup, before anything uses the cache.  Files
    are renamed unread; only an entry in both places is parsed, to keep the
    newer one, so it can be interrupted and run again.  An entry that cannot
    be renamed is copied.
    """
    lookup_dir = cache_dir.with_name("lookup")
    try:
        if not lookup_dir.exists():
            lookup_dir.mkdir(parents=True, exist_ok=True)
            if os.geteuid() == 0 and cache_dir.exists():
                owner = cache_dir.stat()
                os.chown(lookup_dir, owner.st_uid, owner.st_gid)
    except OSError as e:
        logger.warning("Could not create %s: %s", lookup_dir, e)
        return
    if not _can_write(lookup_dir):
        return

    failures: list[OSError] = []
    for old in [*cache_dir.glob("concept_*.json"), *cache_dir.glob("_not_found.json")]:
        new = lookup_dir / old.name
        try:
            if not new.exists():
                shutil.move(old, new)
            elif old.name == "_not_found.json":
                entries = _read_json(old).get("entries", {})
                for key, entry in _read_json(new).get("entries", {}).items():
                    if entry.get("cached_at", 0) >= entries.get(key, {}).get("cached_at", 0):
                        entries[key] = entry
                _write_cache_file(new, {"entries": entries})
                old.unlink()
            elif _read_json(old).get("_cached_at", 0) > _read_json(new).get("_cached_at", 0):
                shutil.move(old, new)
            else:
                old.unlink()
        except FileNotFoundError:
            pass  # another process starting up has just moved it
        except OSError as e:
            failures.append(e)
    if failures:
        logger.warning("Could not move %d entries to %s, the first: %s", len(failures), lookup_dir, failures[0])


def _write_cache_file(cache_path: Path, data: dict) -> None:
    """Replace *cache_path* with *data* as JSON.

    Replaced rather than rewritten in place, so only the directory has to be
    writable: a file left owned by another user (a CLI command run as root)
    would otherwise fail every write, and the refresh loop would keep picking
    the same never-updated entry.
    """
    write_atomically(cache_path, json.dumps(data, ensure_ascii=False, indent=2), durable=False)


def _get_not_found_cache_path(cache_dir: Path) -> Path:
    return lookup_cache_dir(cache_dir) / "_not_found.json"


#: How stale ``_last_accessed`` may get before a cache hit re-stamps it.
_ACCESS_STAMP_INTERVAL = 86400


def _load_from_cache(cache_path: Path, ttl: int = CACHE_TTL_SECONDS) -> dict | None:  # noqa: ARG001
    """Load cached data if it exists.

    The *ttl* parameter is retained for call-site compatibility but is no longer
    enforced — freshness is maintained by the background :func:`cache_refresh_loop`
    rather than by hard expiry.  Stale-but-present data is always returned.

    Stamps ``_last_accessed`` so that :func:`prune_cache` can distinguish
    recently-used entries from abandoned ones — at most once a day, since
    pruning works in months and a stamp rewrites the whole file.
    """
    try:
        with open(cache_path, encoding="utf-8") as f:
            data: dict = json.load(f)
        now = time.time()
        if now - data.get("_last_accessed", 0) > _ACCESS_STAMP_INTERVAL:
            data["_last_accessed"] = now
            try:
                _write_cache_file(cache_path, data)
            except OSError as e:
                logger.debug("Cache access-stamp failed for %s: %s", cache_path, e)
        return data
    except FileNotFoundError:
        return None
    except (json.JSONDecodeError, OSError) as e:
        logger.debug("Cache read failed for %s: %s", cache_path, e)
        return None


def _save_to_cache(
    cache_path: Path,
    data: dict,
    *,
    last_accessed: float | None = None,
    cache_key: str | None = None,
) -> bool:
    """Save data to a cache file, stamping ``_cached_at``.  Returns whether it was written.

    Args:
        last_accessed: When provided (e.g. during a background refresh that should
            not reset the access clock), the value is written as ``_last_accessed``
            instead of being left absent.  Pass ``None`` (default) to omit the field
            so that the next :func:`_load_from_cache` hit stamps it with the real
            access time.
        cache_key: When provided, stored as ``_cache_key`` so that
            :func:`_refresh_entry` can re-fetch the entry without external context.
    """
    payload = {**data, "_cached_at": time.time()}
    if last_accessed is not None:
        payload["_last_accessed"] = last_accessed
    if cache_key is not None:
        payload["_cache_key"] = cache_key
    try:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        _write_cache_file(cache_path, payload)
    except OSError as e:
        logger.warning("Cache write failed for %s: %s", cache_path, e)
        return False
    return True


def _infer_cache_key(cache_path: Path, data: dict) -> str | None:
    """Infer the cache key for legacy entries written before ``_cache_key`` was stored.

    Uses two strategies:

    * **labels / alt_labels / description** — reconstructs the key from the ``uri``
      and ``source`` fields in *data* (both are always stored) and verifies with the
      embedded SHA-256 hash in the filename.
    * **concept** — replaces the first three underscores in the filename stem with
      colons (reversing the safe-key encoding for the three ``concept:src:lang:label``
      separators) and verifies with the embedded hash.

    Returns ``None`` when the key cannot be reliably inferred, e.g. a label
    containing characters the safe-key encoding also turns into ``_``.  OFF
    concept entries (written without ``_cache_key`` by ``services/off.py``) are
    usually inferable through strategy 2, and :func:`_upstream_lookup` refreshes
    them from the local taxonomy.
    """
    # Extract the 16-char SHA-256 prefix that _get_cache_path embeds in the filename.
    stem = cache_path.stem  # e.g. "concept_agrovoc_en_lentils_35e5ed0dc7b6ae8c"
    parts = stem.rsplit("_", 1)
    if len(parts) != 2 or len(parts[1]) != 16:  # noqa: PLR2004
        return None
    name_part, file_hash = parts

    # Strategy 1: labels / alt_labels / description — key is {prefix}:{source}:{uri_hash}
    uri: str = data.get("uri", "")
    source: str = data.get("source", "")
    if uri.startswith(("http://", "https://")) and source:
        uri_hash = hashlib.md5(uri.encode()).hexdigest()[:16]  # noqa: S324
        for prefix in ("labels", "alt_labels", "description"):
            candidate = f"{prefix}:{source}:{uri_hash}"
            if hashlib.sha256(candidate.encode()).hexdigest()[:16] == file_hash:
                return candidate

    # Strategy 2: concept — key is concept:{source}:{lang}:{label}
    # The safe-key encoding replaces every non-alphanumeric char with "_", so the
    # three ":" separators all became "_".  Replacing the first three "_" with ":"
    # recovers the original key for any label that doesn't itself start with a
    # non-alphanumeric character (the common case).
    candidate = name_part.replace("_", ":", 3)
    if hashlib.sha256(candidate.encode()).hexdigest()[:16] == file_hash:
        return candidate

    return None


def _find_oldest_cache_entry(cache_dir: Path) -> tuple[Path, float] | None:
    """Return ``(path, timestamp)`` of the least-recently-*refreshed* cache file.

    Both *cache_dir* and the lookup cache beside it are scanned.

    The timestamp is ``_cached_at`` — the time the entry was last fetched from upstream.
    ``_last_accessed`` is intentionally ignored here: it tracks user access for LRU
    pruning purposes, but sorting by it would cause the refresh loop to spin on the same
    entry forever (because ``_last_accessed`` is preserved across background refreshes
    while ``_cached_at`` is updated, so the refreshed entry would always look "oldest").

    ``_not_found.json`` is skipped (it is a compound index, not a single entry),
    and so is what cannot be written: refreshing it would fail each time.

    Entries with a ``_cache_key`` are always eligible.  Legacy entries that lack
    ``_cache_key`` are included when :func:`_infer_cache_key` can reconstruct their key
    (covering SKOS entries written before the field was added).  Entries whose key
    cannot be inferred are skipped, as are entries whose last refresh failed
    and whose ``_refresh_retry_after`` has not yet come (see
    :func:`_mark_refresh_failed`), so the loop never spins on them.

    Returns ``None`` when the directory is empty or contains no eligible entries.
    """
    oldest_path: Path | None = None
    oldest_ts: float = float("inf")
    now = time.time()

    for cache_path in cache_files(cache_dir):
        if cache_path.name == "_not_found.json" or not _can_write(cache_path.parent):
            continue
        try:
            with open(cache_path, encoding="utf-8") as f:
                data: dict = json.load(f)
        except (json.JSONDecodeError, OSError):
            continue
        if not data.get("_cache_key"):
            # Legacy entry — only include it if we can infer the key at refresh time.
            if _infer_cache_key(cache_path, data) is None:
                continue
        if data.get("_refresh_retry_after", 0) > now:
            continue
        ts = data.get("_cached_at", float("inf"))
        if ts < oldest_ts:
            oldest_ts = ts
            oldest_path = cache_path

    if oldest_path is None:
        return None
    return oldest_path, oldest_ts


def _refresh_entry(cache_path: Path, cache_dir: Path) -> bool:
    """Re-fetch the upstream data for a single cache entry in-place.

    Reads ``_cache_key`` from the file to determine the entry type and fetch
    parameters, calls the appropriate upstream function, then writes the result
    back preserving the original ``_last_accessed`` timestamp so the access
    clock is not reset by the background refresh.

    Returns ``True`` on success, ``False`` when the entry cannot be refreshed
    (not writable, missing key, unknown type, upstream error, etc.).
    """
    if not _can_write(cache_path.parent):
        return False
    try:
        with open(cache_path, encoding="utf-8") as f:
            data: dict = json.load(f)
    except (json.JSONDecodeError, OSError) as e:
        logger.debug("Refresh skipped — cannot read %s: %s", cache_path, e)
        return False

    cache_key: str | None = data.get("_cache_key")
    if not cache_key:
        cache_key = _infer_cache_key(cache_path, data)
        if not cache_key:
            logger.debug("Refresh skipped — cannot infer cache key from %s", cache_path.name)
            return False
        logger.debug("Inferred cache key for legacy entry %s: %s", cache_path.name, cache_key)

    last_accessed: float | None = data.get("_last_accessed")

    try:
        prefix, *rest = cache_key.split(":", 1)
        tail = rest[0] if rest else ""

        if prefix == "concept":
            # key: concept:{source}:{lang}:{label}
            parts = tail.split(":", 2)
            if len(parts) < 3:  # noqa: PLR2004
                return False
            source, lang, label = parts
            concept, query_failed = _upstream_lookup(label, lang, source, cache_dir)
            if query_failed:
                return False
            new_data = concept if concept else {}
            # Refreshed even when upstream no longer has it: a False here
            # would make the loop back off as if upstream had failed.  An
            # unwritable cache is a failure, though, or the entry stays the
            # oldest and the loop spins on it.
            return _save_to_cache(cache_path, new_data, last_accessed=last_accessed, cache_key=cache_key)

        elif prefix in ("labels", "alt_labels"):
            uri = data.get("uri", "")
            source = data.get("source", "")
            if not uri or not source:
                return False
            if prefix == "labels":
                languages = list(data.get("languages") or (data.get("labels") or {}).keys()) or ["en"]
                result = _upstream_get_labels(uri, source, languages)
                if result is None:
                    return False
                new_data = {"uri": uri, "source": source, "labels": result, "languages": languages}
            else:
                languages = list((data.get("alt_labels") or {}).keys()) or ["en"]
                result = _upstream_get_alt_labels(uri, source, languages)
                if result is None:
                    return False
                new_data = {"uri": uri, "source": source, "alt_labels": result}
            return _save_to_cache(cache_path, new_data, last_accessed=last_accessed, cache_key=cache_key)

        elif prefix == "description":
            uri = data.get("uri", "")
            source = data.get("source", "")
            lang = data.get("lang", "en")
            if not uri or not source:
                return False
            desc = _upstream_get_description(uri, source, lang)
            new_data = {"uri": uri, "source": source, "lang": lang, "description": desc}
            return _save_to_cache(cache_path, new_data, last_accessed=last_accessed, cache_key=cache_key)

    except Exception as exc:  # noqa: BLE001
        logger.debug("Refresh failed for %s: %s", cache_path, exc)

    return False


def _mark_refresh_failed(cache_path: Path) -> None:
    """Record a failed refresh in the entry itself, and when to try it again.

    The wait doubles with each consecutive failure, from ``TRANSIENT_TTL_SECONDS``
    up to ``_REFRESH_RETRY_MAX``, so an entry that can never be refreshed stops
    taking turns from healthy ones.  It lives in the file so it survives a
    restart; the cached data is left alone, and a successful
    :func:`_save_to_cache` writes the entry afresh without these fields.
    """
    try:
        with open(cache_path, encoding="utf-8") as f:
            data: dict = json.load(f)
    except (json.JSONDecodeError, OSError):
        return
    failures = int(data.get("_refresh_failures", 0)) + 1
    delay = min(_REFRESH_RETRY_MAX, TRANSIENT_TTL_SECONDS * 2.0 ** min(failures - 1, 20))
    data["_refresh_failures"] = failures
    data["_refresh_retry_after"] = time.time() + delay
    try:
        _write_cache_file(cache_path, data)
    except OSError as e:
        logger.warning("Could not record failed refresh in %s: %s", cache_path, e)


def cache_refresh_config() -> tuple[float, float]:
    """The refresh loop's ``(max_age_seconds, divisor)``, from the environment.

    ``TINGBOK_CACHE_MAX_AGE_DAYS`` — how old (in days) the oldest entry must be
    before it is considered stale (default: 90).

    ``TINGBOK_CACHE_REFRESH_DIVISOR`` — controls sleep between refreshes;
    ``sleep = (max_age - age) / divisor`` (default: 200).
    """
    import os  # noqa: PLC0415

    max_age_days = float(os.environ.get("TINGBOK_CACHE_MAX_AGE_DAYS", "90"))
    divisor = float(os.environ.get("TINGBOK_CACHE_REFRESH_DIVISOR", "200"))
    return max_age_days * 86400, divisor


async def cache_refresh_loop(
    cache_dir: Path,
    max_age_seconds: float = CACHE_TTL_SECONDS,
    divisor: float = 100.0,
) -> None:
    """Background task: continuously refresh the oldest cache entry.

    Sleep duration is proportional to how fresh the oldest entry is::

        sleep = max(0, (max_age_seconds - age_seconds) / divisor)

    When the oldest entry is younger than *max_age_seconds*, the task sleeps
    for a while before checking again.  When it is at or past *max_age_seconds*,
    the task refreshes immediately and loops without sleeping.

    Args:
        cache_dir:       The SKOS cache directory.  It and the ``lookup/``
                         directory beside it are scanned for the oldest entry.
        max_age_seconds: Target freshness window (default: ``CACHE_TTL_SECONDS``).
        divisor:         Controls refresh aggressiveness.  Higher values mean
                         longer sleeps and less frequent refreshes (default: 100).
    """
    import asyncio  # noqa: PLC0415

    global _next_refresh_at  # noqa: PLW0603

    logger.info(
        "Cache refresh loop started (max_age=%.0fd, divisor=%.0f)",
        max_age_seconds / 86400,
        divisor,
    )
    # A failed refresh leaves the entry the oldest, and a stale entry means no
    # sleep, so without this the loop spins on one entry, re-reading the whole
    # cache directory each time, and hammers an upstream that is already
    # refusing (429) or unreachable.  Failed entries are set aside (recorded
    # in the entry, see _mark_refresh_failed) and consecutive failures back off.
    consecutive_failures = 0
    while True:
        oldest = _find_oldest_cache_entry(cache_dir)
        if oldest is None:
            _next_refresh_at = time.time() + 3600
            await asyncio.sleep(3600)
            continue

        cache_path, oldest_ts = oldest
        age = time.time() - oldest_ts
        sleep_secs = max(0.0, (max_age_seconds - age) / divisor)
        if consecutive_failures:
            sleep_secs = max(sleep_secs, _refresh_backoff(consecutive_failures))

        _next_refresh_at = time.time() + sleep_secs
        if sleep_secs > 0:
            logger.debug(
                "Oldest cache entry is %.1fd old; sleeping %.0fs before refresh",
                age / 86400,
                sleep_secs,
            )
            await asyncio.sleep(sleep_secs)

        logger.debug("Refreshing oldest cache entry: %s (age %.1fd)", cache_path.name, age / 86400)
        if await asyncio.to_thread(_refresh_entry, cache_path, cache_dir):
            consecutive_failures = 0
        else:
            consecutive_failures += 1
            await asyncio.to_thread(_mark_refresh_failed, cache_path)


_not_found_cache_lock = threading.Lock()


def _is_in_not_found_cache(cache_dir: Path, key: str, ttl: int = CACHE_TTL_SECONDS) -> bool:
    """Return True if *key* is present (and not expired) in the not-found cache.

    Transient entries (timeouts/connection errors) use ``TRANSIENT_TTL_SECONDS``
    regardless of the *ttl* argument.
    """
    entry = _read_json(_get_not_found_cache_path(cache_dir)).get("entries", {}).get(key)
    if entry is None:
        return False
    effective_ttl = TRANSIENT_TTL_SECONDS if entry.get("transient") else ttl
    return time.time() - entry.get("cached_at", 0) <= effective_ttl


def lookup_failed_recently(label: str, lang: str, source: str, cache_dir: Path) -> bool:
    """Did the last :func:`lookup_concept` for this fail, rather than find nothing?

    True for as long as the failure stands in for an answer
    (``TRANSIENT_TTL_SECONDS``): until then ``lookup_concept`` returns ``None``
    without asking *source* again.
    """
    key = _concept_cache_key(label, lang, source)
    entry = _read_json(_get_not_found_cache_path(cache_dir)).get("entries", {}).get(key) or {}
    return bool(entry.get("transient")) and _is_in_not_found_cache(cache_dir, key)


def _concept_cache_key(label: str, lang: str, source: str) -> str:
    return f"concept:{source}:{lang}:{label.lower()}"


def _add_to_not_found_cache(cache_dir: Path, key: str, *, transient: bool = False) -> None:
    """Add *key* to the consolidated not-found cache file.

    Args:
        transient: When True the entry is a transient failure (timeout / connection
            error) and will expire after ``TRANSIENT_TTL_SECONDS`` instead of the
            normal 60-day TTL.
    """
    cache_path = _get_not_found_cache_path(cache_dir)
    entry: dict = {"cached_at": time.time()}
    if transient:
        entry["transient"] = True
    # One file for all keys: without the lock, sources asked in parallel
    # threads overwrite each other's entries.
    with _not_found_cache_lock:
        data = _read_json(cache_path)
        data.setdefault("entries", {})[key] = entry
        try:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            _write_cache_file(cache_path, data)
        except OSError as e:
            logger.warning("Not-found cache write failed: %s", e)


def _broader_to_uris(broader: list) -> list[str]:
    """Normalise the broader list to a plain list of URI strings.

    Cache files from inventory-md store broader as ``list[dict]`` with
    ``{"uri": ..., "label": ...}``; older entries may be plain strings.
    """
    result: list[str] = []
    for item in broader:
        if isinstance(item, str) and item:
            result.append(item)
        elif isinstance(item, dict):
            uri = item.get("uri", "")
            if uri:
                result.append(uri)
    return result


def normalize_label(label: str) -> str:
    """Normalise a concept label into a path component (lowercase, underscores)."""
    return label.lower().replace(" ", "_").replace("-", "_")


# ---------------------------------------------------------------------------
# Public service functions
# ---------------------------------------------------------------------------


def lookup_concept(label: str, lang: str, source: str, cache_dir: Path) -> dict | None:
    """Look up a concept by label, serving from cache when possible.

    Returns a concept dict (compatible with inventory-md cache format) or
    ``None`` if the concept was not found.

    Args:
        label:     Human-readable label to search for (e.g. ``"potatoes"``).
        lang:      BCP-47 language code (e.g. ``"en"``, ``"nb"``).
        source:    Taxonomy source: ``"agrovoc"``, ``"dbpedia"``, or ``"wikidata"``.
        cache_dir: Path to the SKOS cache directory.
    """
    cache_key = _concept_cache_key(label, lang, source)
    cache_path = _get_cache_path(lookup_cache_dir(cache_dir), cache_key)

    cached = _load_from_cache(cache_path)
    if cached is not None and cached.get("uri"):
        # Evict stale DBpedia results that are list/disambiguation articles
        # (cached before these filters were added)
        if source == "dbpedia" and is_junk_uri(cached["uri"]):
            logger.debug("Evicting stale DBpedia junk-URI cache entry for '%s'", label)
            try:
                cache_path.unlink()
            except OSError:
                pass
        else:
            return cached

    if _is_in_not_found_cache(cache_dir, cache_key):
        return None

    concept, query_failed = _upstream_lookup(label, lang, source, cache_dir)

    if query_failed:
        _add_to_not_found_cache(cache_dir, cache_key, transient=True)
        raise UpstreamError(f"{source} request failed transiently for '{label}'")

    if concept:
        _save_to_cache(cache_path, concept, cache_key=cache_key)
    else:
        _add_to_not_found_cache(cache_dir, cache_key)

    return concept


def get_labels(uri: str, languages: list[str], source: str, cache_dir: Path) -> dict[str, str]:
    """Fetch labels for a concept URI in the requested languages.

    Serves from cache when available; falls back to upstream REST APIs.

    The cache entry is the URI's, shared by every caller, so it records the
    languages it was fetched for (``languages``): a call asking for one it
    lacks fetches again, for those and the ones already recorded, and stores
    the result.  Without that, an entry first written for ``["en"]`` would
    answer every later call with English only.  An entry from before the
    languages were recorded counts as fetched for the languages it holds.
    When that fetch fails, the languages already cached are still answered.

    Args:
        uri:       Full SKOS concept URI.
        languages: List of BCP-47 language codes to return.
        source:    Taxonomy source: ``"agrovoc"``, ``"dbpedia"``, or ``"wikidata"``.
        cache_dir: Path to the SKOS cache directory.
    """
    if not uri or not languages:
        return {}

    uri_hash = hashlib.md5(uri.encode()).hexdigest()[:16]  # noqa: S324 — non-crypto use
    cache_key = f"labels:{source}:{uri_hash}"
    cache_path = _get_cache_path(cache_dir, cache_key)

    cached = _load_from_cache(cache_path) or {}
    cached_labels: dict[str, str] = cached.get("labels") or {}
    known = list(cached.get("languages") or cached_labels)
    if cached and all(lang in known for lang in languages):
        return {lang: cached_labels[lang] for lang in languages if lang in cached_labels}

    fetch_languages = [*languages, *(lang for lang in known if lang not in languages)]
    all_labels = _upstream_get_labels(uri, source, fetch_languages)
    if all_labels is None:
        # Transient error — do not cache; caller gets what is cached this time
        return {lang: cached_labels[lang] for lang in languages if lang in cached_labels}
    # Cache even an empty dict so we don't re-query on every run
    _save_to_cache(
        cache_path,
        {"uri": uri, "source": source, "labels": all_labels, "languages": fetch_languages},
        cache_key=cache_key,
    )
    return {lang: all_labels[lang] for lang in languages if lang in all_labels}


def get_alt_labels(uri: str, languages: list[str], source: str, cache_dir: Path) -> dict[str, list[str]]:
    """Fetch alternative labels (synonyms) for a concept URI.

    Serves from cache when available; falls back to upstream REST APIs.

    Args:
        uri:       Full SKOS concept URI.
        languages: List of BCP-47 language codes to return.
        source:    Taxonomy source: ``"agrovoc"``, ``"dbpedia"``, or ``"wikidata"``.
        cache_dir: Path to the SKOS cache directory.

    Returns:
        Dict mapping language code to list of alternative labels.
    """
    if not uri or not languages:
        return {}

    uri_hash = hashlib.md5(uri.encode()).hexdigest()[:16]  # noqa: S324 — non-crypto use
    cache_key = f"alt_labels:{source}:{uri_hash}"
    cache_path = _get_cache_path(cache_dir, cache_key)

    cached = _load_from_cache(cache_path)
    if cached is not None:
        cached_alts: dict[str, list[str]] = cached.get("alt_labels", {})
        return {lang: cached_alts[lang] for lang in languages if lang in cached_alts}

    all_alts = _upstream_get_alt_labels(uri, source, languages)
    if all_alts is None:
        # Transient error — do not cache
        return {}
    _save_to_cache(cache_path, {"uri": uri, "source": source, "alt_labels": all_alts}, cache_key=cache_key)
    return {lang: all_alts[lang] for lang in languages if lang in all_alts}


def get_labels_batch(uris: list[str], languages: list[str], source: str, cache_dir: Path) -> dict[str, dict[str, str]]:
    """Fetch labels for multiple URIs in the requested languages.

    Each URI is served from cache independently; uncached URIs trigger one
    upstream REST call each.

    Args:
        uris:      List of SKOS concept URIs.
        languages: List of BCP-47 language codes to return.
        source:    Taxonomy source: ``"agrovoc"``, ``"dbpedia"``, or ``"wikidata"``.
        cache_dir: Path to the SKOS cache directory.

    Returns:
        Dict mapping each URI to a ``{lang: label}`` dict.
    """
    return {uri: get_labels(uri, languages, source, cache_dir) for uri in uris}


def build_hierarchy_paths(
    label: str,
    lang: str,
    source: str,
    cache_dir: Path,
    *,
    _current_path: list[str] | None = None,
    _current_uris: list[str] | None = None,
    _visited_uris: frozenset[str] | None = None,
    _depth: int = 0,
    _max_depth: int = 15,
) -> tuple[list[str], bool, dict[str, str]]:
    """Recursively build full hierarchy paths from a concept to its root(s).

    Follows the same algorithm as inventory-md's ``build_skos_hierarchy_paths``:
    starting from *label*, each broader concept is looked up (cache then
    upstream) and the path is extended until a root is reached.  Root labels
    are normalised via :data:`ROOT_MAPPING`.

    Args:
        label:     Concept label to look up (e.g. ``"potatoes"``).
        lang:      BCP-47 language code.
        source:    Taxonomy source (``"agrovoc"``, ``"dbpedia"``, ``"wikidata"``).
        cache_dir: Path to the SKOS cache directory.

    Returns:
        Tuple of (paths, found, uri_map) where

        * *paths* — list of hierarchy path strings
          (e.g. ``["food/vegetables/potatoes"]``),
        * *found* — whether the concept was found at all,
        * *uri_map* — ``{concept_id: uri}`` for each non-root path segment.
    """
    if _current_path is None:
        _current_path = []
    if _current_uris is None:
        _current_uris = []
    if _visited_uris is None:
        _visited_uris = frozenset()

    if _depth >= _max_depth:
        logger.debug("Max hierarchy depth reached for label '%s'", label)
        return [], False, {}

    try:
        concept = lookup_concept(label, lang, source, cache_dir)
    except UpstreamError:
        return [], False, {}
    if concept is None:
        return [], False, {}

    uri: str = concept.get("uri") or ""
    if uri and uri in _visited_uris:
        # Cycle detected — stop recursion here
        return [], True, {}
    new_visited = (_visited_uris | {uri}) if uri else _visited_uris

    pref_label: str = concept.get("prefLabel") or label
    normalized = normalize_label(pref_label)

    # Prepend current label (building path bottom-up: root first when complete)
    new_path = [normalized] + _current_path
    new_uris = [uri] + _current_uris

    broader: list = concept.get("broader", [])

    if not broader:
        # This is a root concept — apply root mapping and emit the path.  The
        # mapping is for what hangs from the root: a root looked up itself
        # keeps its name, or "product" would be answered with food.
        root_label = pref_label.lower()
        root_map = ROOT_MAPPING.get(source, {})
        root_was_mapped = root_label in root_map and bool(_current_path)
        if root_was_mapped:
            new_path[0] = root_map[root_label]

        full_path = "/".join(new_path)

        # Build URI map, skipping mapped (synthetic) roots
        start_idx = 1 if root_was_mapped else 0
        uri_map: dict[str, str] = {}
        for i in range(start_idx, len(new_path)):
            concept_id = "/".join(new_path[: i + 1])
            if concept_id not in uri_map and new_uris[i]:
                uri_map[concept_id] = new_uris[i]

        return [full_path], True, uri_map

    # Recurse for each broader concept
    all_paths: list[str] = []
    all_uri_maps: dict[str, str] = {}

    for broader_item in broader:
        if isinstance(broader_item, dict):
            broader_label = broader_item.get("label", "")
        else:
            broader_label = str(broader_item)
        if not broader_label:
            continue
        if broader_label.lower() in _HIERARCHY_DEAD_ENDS:
            logger.debug("Skipping abstract dead-end broader concept '%s'", broader_label)
            continue

        sub_paths, sub_found, sub_uri_map = build_hierarchy_paths(
            broader_label,
            lang,
            source,
            cache_dir,
            _current_path=new_path,
            _current_uris=new_uris,
            _visited_uris=new_visited,
            _depth=_depth + 1,
            _max_depth=_max_depth,
        )
        if sub_found:
            all_paths.extend(sub_paths)
            all_uri_maps.update(sub_uri_map)

    if not all_paths:
        # No broader concept resolved — emit a partial path from what we have
        full_path = "/".join(new_path)
        uri_map = {}
        for i in range(len(new_path)):
            concept_id = "/".join(new_path[: i + 1])
            if concept_id not in uri_map and new_uris[i]:
                uri_map[concept_id] = new_uris[i]
        return [full_path], bool(uri), uri_map

    return all_paths, True, all_uri_maps


def uri_to_source(uri: str) -> str | None:
    """Map a concept URI to its source name.

    Thin re-export of :func:`tingbok.sources.uri_to_source`, kept here because
    this is where callers have always imported it from.  The URI prefixes live
    in :data:`tingbok.sources.SOURCES`, which is also what ``GET /api/sources``
    serves, so a new source needs adding in exactly one place.

    Args:
        uri: Any URI stored in ``source_uris`` (e.g. ``"http://dbpedia.org/resource/Food"``
             or ``"off:en:potatoes"`` or ``"gpt:632"``).

    Returns:
        Source name string (``"agrovoc"``, ``"dbpedia"``, ``"wikidata"``, ``"off"``,
        ``"gpt"``) or ``None`` if the URI does not match a known source or is one
        of tingbok's own concept URIs.
    """
    return _registry_uri_to_source(uri)


def get_description(uri: str, source: str, lang: str, cache_dir: Path) -> str | None:
    """Fetch a human-readable description for a concept URI.

    Checks the labels cache first (descriptions are stored alongside labels when
    ``get_labels`` fetches from an upstream source that returns descriptions).
    Falls back to a live upstream call for DBpedia and Wikidata if not cached.

    Only DBpedia and Wikidata provide reliable descriptions; AGROVOC, OFF, and
    GPT are not supported and return ``None``.

    Args:
        uri:       Full concept URI.
        source:    Taxonomy source (``"dbpedia"`` or ``"wikidata"``).
        lang:      Preferred language code for the description (e.g. ``"en"``).
        cache_dir: Path to the SKOS cache directory.

    Returns:
        Description string, or ``None`` if unavailable.
    """
    if source not in ("dbpedia", "wikidata"):
        return None

    uri_hash = hashlib.md5(uri.encode()).hexdigest()[:16]  # noqa: S324 — non-crypto use
    # Use a separate "description:" prefix so this cache is independent of the labels cache.
    # If we shared the labels cache key, a previously cached labels entry (without a
    # "description" key) would block description fetching forever.
    cache_key = f"description:{source}:{uri_hash}"
    cache_path = _get_cache_path(cache_dir, cache_key)

    cached = _load_from_cache(cache_path)
    if cached is not None:
        return cached.get("description")

    try:
        desc = _upstream_get_description(uri, source, lang)
    except UpstreamError as e:
        logger.debug("%s", e)
        return None
    _save_to_cache(cache_path, {"uri": uri, "source": source, "lang": lang, "description": desc}, cache_key=cache_key)
    return desc


def _upstream_get_description(uri: str, source: str, lang: str) -> str | None:
    """Fetch a description from the appropriate upstream source.

    Raises :class:`UpstreamError` on a transient failure, which callers must
    not cache: ``None`` means the source has no description.
    """
    if source == "dbpedia":
        return _get_dbpedia_description(uri, lang)
    if source == "wikidata":
        return _get_wikidata_description(uri, lang)
    return None


def _dbpedia_data_uri(uri: str) -> str | None:
    """Return the JSON data URI for a DBpedia resource URI, or ``None``.

    DBpedia serves the machine-readable form of ``<host>/resource/<name>`` at
    ``<host>/data/<name>.json``.  Every fetcher here used to spell that out as
    ``uri.replace("http://dbpedia.org/resource/", "https://dbpedia.org/data/")``
    — which matched neither the https:// form the vocabulary actually stores
    (284 of 284 concepts) nor the language subdomains that turn up in client
    data, and silently left the URI unchanged in both cases.  Rebuilding it
    from the host and the local name handles all of them, and keeps the source
    host rather than redirecting a ``de.dbpedia.org`` lookup to the English
    site, which would answer about a different article.
    """
    match = re.match(r"^https?://([^/]+)/resource/(.+)$", uri)
    if not match or uri_to_source(uri) != "dbpedia":
        return None
    host, local = match.groups()
    return f"https://{host}/data/{local}.json"


def _dbpedia_resource_keys(uri: str) -> tuple[str, ...]:
    """The keys a DBpedia data document may describe *uri* under.

    The document is keyed by the resource IRI, and DBpedia's canonical spelling
    of that is ``http://`` — while the vocabulary stores ``https://`` for all
    284 of its DBpedia concepts.  Looking it up under the URI as given finds
    nothing, so the fetch succeeds and the parse comes back empty, which the
    caller caches as a definitive answer.  Canonical spelling first.
    """
    without_scheme = uri.split("://", 1)[-1]
    return (f"http://{without_scheme}", f"https://{without_scheme}")


def _dbpedia_resource_data(data: dict, uri: str) -> dict:
    """Pull *uri*'s own entry out of a DBpedia data document."""
    for key in _dbpedia_resource_keys(uri):
        entry = data.get(key)
        if entry:
            return entry
    return {}


def _get_dbpedia_description(uri: str, lang: str) -> str | None:
    """Fetch rdfs:comment for a DBpedia resource via the data API."""
    data_uri = _dbpedia_data_uri(uri)
    if data_uri is None:
        return None
    try:
        with niquests.Session() as session:
            response = session.get(data_uri, timeout=DEFAULT_TIMEOUT)
            response.raise_for_status()
    except niquests.exceptions.RequestException as e:
        raise UpstreamError(f"DBpedia description fetch failed for {uri}: {e}") from e
    data = _parse_json(response, uri)
    if data is None:
        return None

    resource_data = _dbpedia_resource_data(data, uri)
    for predicate in (
        "http://www.w3.org/2000/01/rdf-schema#comment",
        "http://dbpedia.org/ontology/description",
    ):
        for entry in resource_data.get(predicate, []):
            if entry.get("lang") == lang:
                value = entry.get("value", "")
                if value:
                    return value
    return None


def _get_wikidata_description(uri: str, lang: str) -> str | None:
    """Fetch the description for a Wikidata item via the Wikibase REST API."""
    qid = uri.rstrip("/").split("/")[-1]
    if not qid.startswith("Q"):
        return None
    url = f"https://www.wikidata.org/w/rest.php/wikibase/v1/entities/items/{qid}/descriptions"
    headers = _WIKIDATA_HEADERS
    try:
        response = _wikidata_get(url, headers=headers)
    except niquests.exceptions.RequestException as e:
        raise UpstreamError(f"Wikidata description fetch failed for {uri}: {e}") from e
    data = _parse_json(response, uri)
    if data is None:
        return None
    return data.get(lang) or None


def cache_stats(cache_dir: Path) -> dict[str, int | str]:
    """Return statistics about the SKOS cache and the lookup cache beside it.

    Args:
        cache_dir: Path to the SKOS cache directory.

    Returns:
        Dict with ``concept_count``, ``labels_count``, ``not_found_count``,
        and ``cache_dir`` entries.
    """
    concept_count = 0
    labels_count = 0
    not_found_count = 0

    for cache_file in cache_files(cache_dir):
        if cache_file.name == "_not_found.json":
            # Count not-found entries inside the consolidated file
            try:
                with open(cache_file, encoding="utf-8") as f:
                    data = json.load(f)
                not_found_count += len(data.get("entries", {}))
            except (json.JSONDecodeError, OSError):
                pass
            continue

        stem = cache_file.stem  # e.g. "concept_agrovoc_en_potato_abc123"
        if stem.startswith("concept_"):
            concept_count += 1
        elif stem.startswith("labels_"):
            labels_count += 1

    return {
        "concept_count": concept_count,
        "labels_count": labels_count,
        "not_found_count": not_found_count,
        "cache_dir": str(cache_dir),
    }


# ---------------------------------------------------------------------------
# AGROVOC Oxigraph (local) lookup
# ---------------------------------------------------------------------------

#: Module-level cached Oxigraph store (None = not loaded or unavailable).
_agrovoc_store: object | None = None
#: True while a background thread is loading the store.
_agrovoc_loading: bool = False


def _do_load_agrovoc(cache_dir: Path) -> None:
    """Load the AGROVOC Oxigraph store from disk.  Runs in a background thread."""
    global _agrovoc_store, _agrovoc_loading  # noqa: PLW0603
    nt_path = cache_dir / "agrovoc.nt"
    try:
        import pyoxigraph  # noqa: PLC0415

        store = pyoxigraph.Store()
        with open(nt_path, "rb") as f:
            store.load(f, pyoxigraph.RdfFormat.N_TRIPLES)
        _agrovoc_store = store
        logger.info("Loaded AGROVOC Oxigraph store from %s (%d triples)", nt_path, len(store))
    except ImportError:
        logger.debug("pyoxigraph not installed; AGROVOC Oxigraph lookup unavailable")
    except Exception as exc:
        logger.warning("Failed to load AGROVOC Oxigraph store from %s: %s", nt_path, exc)
    finally:
        _agrovoc_loading = False


def load_agrovoc_background(cache_dir: Path) -> None:
    """Start loading the AGROVOC Oxigraph store in a background daemon thread.

    Returns immediately.  The store becomes available via :func:`get_agrovoc_store`
    once loading completes.  Subsequent calls while loading is in progress or
    after the store is already loaded are no-ops.

    Args:
        cache_dir: Directory that may contain ``agrovoc.nt``.
    """
    global _agrovoc_loading  # noqa: PLW0603
    if _agrovoc_store is not None or _agrovoc_loading:
        return
    nt_path = cache_dir / "agrovoc.nt"
    if not nt_path.exists():
        return
    _agrovoc_loading = True
    logger.info("Starting background load of AGROVOC Oxigraph store from %s", nt_path)
    thread = threading.Thread(target=_do_load_agrovoc, args=(cache_dir,), daemon=True)
    thread.start()


def get_agrovoc_store(cache_dir: Path) -> object | None:  # noqa: ARG001
    """Return the loaded pyoxigraph Store for AGROVOC, or ``None`` if unavailable.

    Non-blocking: returns ``None`` while a background load is in progress.
    Callers should fall back to the REST API when this returns ``None``.

    Use :func:`load_agrovoc_background` at application startup to trigger
    background loading so the store becomes available without blocking requests.
    """
    return _agrovoc_store


def _label_variations(label: str) -> list[str]:
    """Singular/plural label variations for AGROVOC SKOS-XL lookup.

    Wraps the shared :func:`tingbok.text.number_variations` and pairs each
    lowercase variant with its title-case form, because SKOS-XL ``literalForm``
    matching in the SPARQL query is case-sensitive.
    """
    with_title: list[str] = []
    for v in number_variations(label):
        with_title.append(v)
        with_title.append(v.title())
    return list(dict.fromkeys(with_title))


def _get_broader_agrovoc_oxigraph(concept_uri: str, lang: str, store: object) -> list[dict]:
    """Fetch ``skos:broader`` concepts from the local Oxigraph store."""
    query = f"""
    PREFIX skos: <http://www.w3.org/2004/02/skos/core#>
    PREFIX skosxl: <http://www.w3.org/2008/05/skos-xl#>

    SELECT DISTINCT ?broader ?label WHERE {{
        <{concept_uri}> skos:broader ?broader .
        ?broader skosxl:prefLabel/skosxl:literalForm ?label .
        FILTER(lang(?label) = "{lang}")
    }}
    LIMIT 10
    """
    try:
        results = store.query(query)  # type: ignore[union-attr]
        broader = [{"uri": r["broader"].value, "label": r["label"].value} for r in results]

        # One level up for richer hierarchy context
        if broader:
            q2 = f"""
            PREFIX skos: <http://www.w3.org/2004/02/skos/core#>
            PREFIX skosxl: <http://www.w3.org/2008/05/skos-xl#>

            SELECT DISTINCT ?broader ?label WHERE {{
                <{broader[0]["uri"]}> skos:broader ?broader .
                ?broader skosxl:prefLabel/skosxl:literalForm ?label .
                FILTER(lang(?label) = "{lang}")
            }}
            LIMIT 5
            """
            results2 = store.query(q2)  # type: ignore[union-attr]
            broader.extend({"uri": r["broader"].value, "label": r["label"].value} for r in results2)
        return broader
    except Exception as exc:
        logger.warning("Oxigraph broader query failed for %s: %s", concept_uri, exc)
        return []


def _get_agrovoc_labels_oxigraph(uri: str, languages: list[str], store: object) -> dict[str, str]:
    """Fetch SKOS-XL prefLabels for *uri* from the local Oxigraph store."""
    query = f"""
    PREFIX skosxl: <http://www.w3.org/2008/05/skos-xl#>
    SELECT DISTINCT ?label WHERE {{
        <{uri}> skosxl:prefLabel/skosxl:literalForm ?label .
    }}
    """
    try:
        results = list(store.query(query))  # type: ignore[union-attr]
        return {r["label"].language: r["label"].value for r in results if r["label"].language in languages}
    except Exception as exc:
        logger.debug("Oxigraph prefLabel query failed for %s: %s", uri, exc)
        return {}


def _get_agrovoc_alt_labels_oxigraph(uri: str, languages: list[str], store: object) -> dict[str, list[str]]:
    """Fetch SKOS-XL altLabels for *uri* from the local Oxigraph store."""
    query = f"""
    PREFIX skosxl: <http://www.w3.org/2008/05/skos-xl#>
    SELECT DISTINCT ?label WHERE {{
        <{uri}> skosxl:altLabel/skosxl:literalForm ?label .
    }}
    """
    try:
        results = list(store.query(query))  # type: ignore[union-attr]
        alts: dict[str, list[str]] = {}
        for r in results:
            lang = r["label"].language
            if lang in languages:
                alts.setdefault(lang, []).append(r["label"].value)
        return alts
    except Exception as exc:
        logger.debug("Oxigraph altLabel query failed for %s: %s", uri, exc)
        return {}


def _lookup_agrovoc_oxigraph(label: str, lang: str, store: object) -> tuple[dict | None, bool]:
    """Look up a concept in AGROVOC via the local Oxigraph store.

    Returns ``(concept_dict, query_failed)``.  When the concept is absent from
    the local store the result is authoritative: ``(None, False)`` — no REST
    fallback is needed.
    """
    for try_label in _label_variations(label):
        for predicate in ("prefLabel", "altLabel"):
            query = f"""
            PREFIX skosxl: <http://www.w3.org/2008/05/skos-xl#>
            SELECT DISTINCT ?concept ?prefLabel WHERE {{
                ?concept skosxl:{predicate}/skosxl:literalForm "{try_label}"@{lang} .
                ?concept skosxl:prefLabel/skosxl:literalForm ?prefLabel .
                FILTER(lang(?prefLabel) = "{lang}")
            }}
            LIMIT 1
            """
            try:
                results = list(store.query(query))  # type: ignore[union-attr]
                if results:
                    concept_uri: str = results[0]["concept"].value
                    pref_label: str = results[0]["prefLabel"].value
                    broader = _get_broader_agrovoc_oxigraph(concept_uri, lang, store)
                    return {
                        "uri": concept_uri,
                        "prefLabel": pref_label,
                        "source": "agrovoc",
                        "broader": broader,
                    }, False
            except Exception as exc:
                logger.debug("Oxigraph query failed for '%s' (%s): %s", try_label, predicate, exc)

    return None, False  # Not found — authoritative


# ---------------------------------------------------------------------------
# Upstream REST lookups
# ---------------------------------------------------------------------------


def _upstream_lookup(label: str, lang: str, source: str, cache_dir: Path) -> tuple[dict | None, bool]:
    """Dispatch to the appropriate upstream source.

    Tries the local Oxigraph store first for AGROVOC (when available), then
    falls back to the REST API.

    Returns ``(concept_or_None, query_failed)``.  ``query_failed=True``
    indicates a transient error; the result must not be added to the
    not-found cache.
    """
    if source == "agrovoc":
        return _lookup_agrovoc(label, lang, cache_dir)
    if source == "dbpedia":
        return _lookup_dbpedia(label, lang)
    if source == "wikidata":
        return _lookup_wikidata(label, lang)
    if source == "off":
        # Not a SKOS endpoint: OFF concepts come from the local taxonomy, but
        # their cache entries share this directory and the background refresh
        # reaches them through here.
        from tingbok.services import off as off_service  # noqa: PLC0415

        if off_service._get_taxonomy() is None:
            return None, True
        return off_service.lookup_concept(label, lang), False
    logger.warning("Unknown SKOS source: %s", source)
    return None, True


def _lookup_agrovoc(label: str, lang: str, cache_dir: Path) -> tuple[dict | None, bool]:
    """Look up a concept in AGROVOC.

    Prefers the local Oxigraph store (``agrovoc.nt`` in *cache_dir*) for
    accuracy and speed.  Falls back to the Skosmos REST API when the local
    store is unavailable.
    """
    store = get_agrovoc_store(cache_dir)
    if store is not None:
        return _lookup_agrovoc_oxigraph(label, lang, store)
    # Fall back to REST — local store not loaded yet (or unavailable)
    logger.info("Querying AGROVOC REST API for concept '%s' (local Oxigraph store not available)", label)
    rest_base = _REST_ENDPOINTS["agrovoc"]
    url = f"{rest_base}/search/"
    params = {"query": label, "lang": lang}
    try:
        with niquests.Session() as session:
            response = session.get(url, params=params, timeout=DEFAULT_TIMEOUT)
            response.raise_for_status()
    except niquests.exceptions.Timeout as e:
        logger.warning("AGROVOC search timed out for '%s': %s", label, e)
        return None, True
    except niquests.exceptions.RequestException as e:
        logger.warning("AGROVOC search failed for '%s': %s", label, e)
        return None, True
    data = _parse_json(response, label)
    if data is None:
        return None, False

    results: list[dict] = data.get("results", [])
    if not results:
        return None, False

    label_lower = label.lower()
    best_match = None
    for result in results:
        pref = result.get("prefLabel", "").lower()
        alts = result.get("altLabel", [])
        alt_list = [a.lower() for a in alts] if isinstance(alts, list) else []
        if pref == label_lower or label_lower in alt_list:
            best_match = result
            break
    if best_match is None:
        best_match = results[0]

    concept_uri: str = best_match.get("uri", "")
    if not concept_uri:
        return None, False

    broader = _get_broader_agrovoc(concept_uri, rest_base, lang)
    return {
        "uri": concept_uri,
        "prefLabel": best_match.get("prefLabel", label),
        "source": "agrovoc",
        "broader": broader,
    }, False


def _get_broader_agrovoc(concept_uri: str, rest_base: str, lang: str) -> list[dict]:
    """Retrieve broader concepts for an AGROVOC URI via REST."""
    url = f"{rest_base}/data/"
    params = {"uri": concept_uri}
    try:
        with niquests.Session() as session:
            response = session.get(url, params=params, timeout=DEFAULT_TIMEOUT)
            response.raise_for_status()
    except niquests.exceptions.RequestException as e:
        logger.warning("AGROVOC data fetch failed for %s: %s", concept_uri, e)
        return []
    concept_data = _parse_json(response, concept_uri)
    if concept_data is None:
        return []

    broader: list[dict] = []
    graph: list[dict] = concept_data.get("graph", [])
    for item in graph:
        if item.get("uri") != concept_uri:
            continue
        broader_refs = item.get("broader", [])
        if isinstance(broader_refs, str):
            broader_refs = [broader_refs]
        elif isinstance(broader_refs, list):
            broader_refs = [b.get("uri") if isinstance(b, dict) else b for b in broader_refs]
        for broader_uri in broader_refs:
            if not broader_uri:
                continue
            label_val = ""
            for node in graph:
                if node.get("uri") != broader_uri:
                    continue
                pref_labels = node.get("prefLabel", [])
                if isinstance(pref_labels, str):
                    label_val = pref_labels
                elif isinstance(pref_labels, list):
                    for pl in pref_labels:
                        if isinstance(pl, dict) and pl.get("lang") == lang:
                            label_val = pl.get("value", "")
                            break
                    if not label_val and pref_labels:
                        first = pref_labels[0]
                        label_val = first.get("value", "") if isinstance(first, dict) else str(first)
                break
            broader.append({"uri": broader_uri, "label": label_val})
    return broader


def _lookup_dbpedia(label: str, lang: str) -> tuple[dict | None, bool]:
    """Look up a concept in DBpedia via the Lookup REST API."""
    url = f"{_REST_ENDPOINTS['dbpedia']}/search"
    params: dict = {"query": label, "format": "JSON", "maxResults": "5"}
    if lang:
        params["language"] = lang
    try:
        with niquests.Session() as session:
            response = session.get(url, params=params, timeout=DEFAULT_TIMEOUT)
            response.raise_for_status()
    except niquests.exceptions.Timeout as e:
        logger.warning("DBpedia lookup timed out for '%s': %s", label, e)
        return None, True
    except niquests.exceptions.RequestException as e:
        logger.warning("DBpedia lookup failed for '%s': %s", label, e)
        return None, True
    data = _parse_json(response, label)
    if data is None:
        return None, False

    # Filter list articles and non-concept entities (persons, places) immediately
    def _result_uri(r: dict) -> str:
        res = r.get("resource", [])
        return res[0] if isinstance(res, list) and res else (res if isinstance(res, str) else "")

    results: list[dict] = [
        r for r in data.get("docs", []) if not is_junk_uri(_result_uri(r)) and not _is_dbpedia_non_concept(r)
    ]
    if not results:
        return None, False

    label_lower = label.lower()
    best = None
    for result in results:
        raw_labels = result.get("label", [])
        labels = raw_labels if isinstance(raw_labels, list) else [raw_labels]
        if any(_strip_html(lbl).lower() == label_lower for lbl in labels):
            best = result
            break
    if best is None:
        # No exact match — accept first result only if it is sufficiently similar
        candidate = results[0]
        raw_labels = candidate.get("label", [])
        candidate_label = _strip_html(raw_labels[0] if isinstance(raw_labels, list) and raw_labels else str(raw_labels))
        if _label_similarity(label, candidate_label) < _LOOKUP_SIMILARITY_THRESHOLD:
            logger.debug(
                "DBpedia fallback result %r rejected for query %r (low similarity)",
                candidate_label,
                label,
            )
            return None, False
        best = candidate

    resource = best.get("resource", [])
    uri = resource[0] if isinstance(resource, list) and resource else (resource if isinstance(resource, str) else "")
    if not uri:
        return None, False
    # Lookup returns some places untyped (Teddy_Stadium for "teddy"): the
    # resource's own data tells.  A failed fetch does not block.
    document = _fetch_dbpedia_document(uri)
    resource_data = _dbpedia_resource_data(document, uri) if document else {}
    if resource_data and _is_dbpedia_non_concept_resource(resource_data):
        logger.debug("DBpedia result %s rejected: a place or building", uri)
        return None, False

    raw_labels = best.get("label", [])
    pref_label = _strip_html(raw_labels[0] if isinstance(raw_labels, list) and raw_labels else str(raw_labels))
    comment = best.get("comment", [])
    raw_description = comment[0] if isinstance(comment, list) and comment else (comment or None)
    description: str | None = _strip_html(raw_description) if raw_description else None

    # Fetch broader from the DBpedia data endpoint (skos:broader); skip list articles
    broader_raw = _get_broader_dbpedia(uri, lang, document)
    broader = [b for b in broader_raw if not is_junk_uri(b.get("uri", ""))]

    return {
        "uri": uri,
        "prefLabel": pref_label,
        "source": "dbpedia",
        "broader": broader,
        "description": description,
    }, False


def _get_broader_dbpedia(uri: str, lang: str, document: dict | None = None) -> list[dict]:
    """Fetch skos:broader concepts for a DBpedia URI via the data API.

    *document* is the data-endpoint document when the caller already has it;
    without it (or when that fetch failed) it is fetched here.
    """
    data = document if document is not None else _fetch_dbpedia_document(uri)
    if data is None:
        return []

    resource_data = _dbpedia_resource_data(data, uri)
    broader_entries = resource_data.get("http://www.w3.org/2004/02/skos/core#broader", [])
    if not broader_entries:
        broader_entries = resource_data.get("http://dbpedia.org/ontology/broader", [])

    result: list[dict] = []
    for entry in broader_entries:
        broader_uri = entry.get("value", "")
        if not broader_uri or entry.get("type") != "uri":
            continue
        # Try to find an rdfs:label for this broader URI in the same response
        broader_data = data.get(broader_uri, {})
        label_val = ""
        for lbl_entry in broader_data.get("http://www.w3.org/2000/01/rdf-schema#label", []):
            if lbl_entry.get("lang") == lang:
                label_val = lbl_entry.get("value", "")
                break
        result.append({"uri": broader_uri, "label": label_val})

    return result


def _lookup_wikidata(label: str, lang: str) -> tuple[dict | None, bool]:
    """Look up a concept in Wikidata via the MediaWiki Action API.

    Uses ``wbsearchentities`` to find candidates, then ``wbgetentities``
    to retrieve P279 (subclass-of) broader links.
    """
    url = "https://www.wikidata.org/w/api.php"
    search_params: dict = {
        "action": "wbsearchentities",
        "search": label,
        "language": lang,
        "type": "item",
        "format": "json",
        "limit": "15",
    }
    headers = _WIKIDATA_HEADERS
    try:
        response = _wikidata_get(url, params=search_params, headers=headers)
    except niquests.exceptions.Timeout as e:
        logger.warning("Wikidata search timed out for '%s': %s", label, e)
        return None, True
    except niquests.exceptions.RequestException as e:
        logger.warning("Wikidata search failed for '%s': %s", label, e)
        return None, True
    data = _parse_json(response, label)
    if data is None:
        return None, False

    results: list[dict] = data.get("search", [])
    if not results:
        return None, False

    label_lower = label.lower()
    best = next((r for r in results if r.get("label", "").lower() == label_lower), None)
    if best is None:
        candidate = results[0]
        candidate_label = candidate.get("label", "")
        if _label_similarity(label, candidate_label) < _LOOKUP_SIMILARITY_THRESHOLD:
            logger.debug(
                "Wikidata fallback result %r rejected for query %r (low similarity)",
                candidate_label,
                label,
            )
            return None, False
        best = candidate
    qid: str = best.get("id", "")
    if not qid:
        return None, False

    uri = f"http://www.wikidata.org/entity/{qid}"
    pref_label = best.get("label", label)
    description = best.get("description")

    # Fetch entity claims (P31 for filtering + P279 for hierarchy) in one request
    entity_claims_url = "https://www.wikidata.org/w/api.php"
    entity_params: dict = {
        "action": "wbgetentities",
        "ids": qid,
        "props": "claims",
        "format": "json",
    }
    try:
        entity_response = _wikidata_get(entity_claims_url, params=entity_params, headers=headers)
        entity_data = _parse_json(entity_response, qid)
        entity = (entity_data or {}).get("entities", {}).get(qid, {})
    except niquests.exceptions.RequestException as e:
        logger.debug("Wikidata entity claims fetch failed for %s: %s", qid, e)
        return None, True  # Transient error

    # Reject persons, geographic places, and disambiguation/list pages
    if _is_wikidata_non_concept(entity):
        logger.debug("Wikidata %s filtered out (person/place/disambiguation)", qid)
        return None, False

    # Reject entities whose P31 value is a subclass/instance of a blocked ancestor.
    p31_qids = _extract_p31_qids(entity)
    if p31_qids:
        p31_parents = _batch_fetch_p279(p31_qids, headers)
        if p31_parents is None:
            return None, True  # Transient: cannot tell whether it is blocked
        if p31_parents & _WIKIDATA_BLOCKED_P31_ANCESTORS:
            logger.debug("Wikidata %s filtered out (P31 is subclass of blocked ancestor)", qid)
            return None, False
        p31_p31_values = _batch_fetch_p31(p31_qids, headers)
        if p31_p31_values is None:
            return None, True
        if p31_p31_values & _WIKIDATA_BLOCKED_P31_ANCESTORS:
            logger.debug("Wikidata %s filtered out (P31's P31 is blocked ancestor)", qid)
            return None, False

    # Extract P279 broader QIDs from the same entity data
    p279_claims = entity.get("claims", {}).get("P279", [])
    broader_qids: list[str] = []
    for claim in p279_claims:
        mainsnak = claim.get("mainsnak", {})
        if mainsnak.get("snaktype") == "value":
            target_qid = mainsnak.get("datavalue", {}).get("value", {}).get("id", "")
            if target_qid:
                broader_qids.append(target_qid)

    # Fetch labels for broader QIDs
    broader: list[dict] = []
    if broader_qids:
        label_params: dict = {
            "action": "wbgetentities",
            "ids": "|".join(broader_qids),
            "props": "labels",
            "languages": lang,
            "format": "json",
        }
        try:
            lbl_response = _wikidata_get(entity_claims_url, params=label_params, headers=headers)
            lbl_data = _parse_json(lbl_response, "|".join(broader_qids))
            entities = (lbl_data or {}).get("entities", {})
            for bqid in broader_qids:
                broader_uri = f"http://www.wikidata.org/entity/{bqid}"
                lbl = entities.get(bqid, {}).get("labels", {}).get(lang, {}).get("value", "")
                broader.append({"uri": broader_uri, "label": lbl})
        except niquests.exceptions.RequestException as e:
            # Transient: blank labels would be cached with the concept for 60 days.
            logger.debug("Wikidata label fetch for broader failed: %s", e)
            return None, True

    return {
        "uri": uri,
        "prefLabel": pref_label,
        "source": "wikidata",
        "broader": broader,
        "description": description,
    }, False


def _get_broader_wikidata(qid: str, lang: str, headers: dict | None = None) -> list[dict]:
    """Fetch P279 (subclass-of) broader links for a Wikidata item."""
    url = "https://www.wikidata.org/w/api.php"
    params: dict = {
        "action": "wbgetentities",
        "ids": qid,
        "props": "claims|labels",
        "languages": lang,
        "format": "json",
    }
    if headers is None:
        headers = _WIKIDATA_HEADERS
    try:
        response = _wikidata_get(url, params=params, headers=headers)
    except niquests.exceptions.RequestException as e:
        logger.debug("Wikidata wbgetentities failed for %s: %s", qid, e)
        return []
    data = _parse_json(response, qid)
    if data is None:
        return []

    entity = data.get("entities", {}).get(qid, {})
    p279_claims = entity.get("claims", {}).get("P279", [])

    broader_qids: list[str] = []
    for claim in p279_claims:
        mainsnak = claim.get("mainsnak", {})
        if mainsnak.get("snaktype") == "value":
            value = mainsnak.get("datavalue", {}).get("value", {})
            target_qid = value.get("id", "")
            if target_qid:
                broader_qids.append(target_qid)

    if not broader_qids:
        return []

    # Fetch labels for all broader QIDs in one request
    label_params: dict = {
        "action": "wbgetentities",
        "ids": "|".join(broader_qids),
        "props": "labels",
        "languages": lang,
        "format": "json",
    }
    try:
        response = _wikidata_get(url, params=label_params, headers=headers)
    except niquests.exceptions.RequestException as e:
        logger.debug("Wikidata label fetch for broader failed: %s", e)
        return [{"uri": f"http://www.wikidata.org/entity/{bqid}", "label": ""} for bqid in broader_qids]
    label_data = _parse_json(response, "|".join(broader_qids))
    if label_data is None:
        return [{"uri": f"http://www.wikidata.org/entity/{bqid}", "label": ""} for bqid in broader_qids]

    broader: list[dict] = []
    entities = label_data.get("entities", {})
    for bqid in broader_qids:
        broader_uri = f"http://www.wikidata.org/entity/{bqid}"
        lbl = entities.get(bqid, {}).get("labels", {}).get(lang, {}).get("value", "")
        broader.append({"uri": broader_uri, "label": lbl})

    return broader


def _upstream_get_alt_labels(uri: str, source: str, languages: list[str]) -> dict[str, list[str]] | None:
    """Fetch alternative labels for a URI from the appropriate upstream source.

    Returns:
        Dict of ``{lang: [altLabel, ...]}`` on success (may be empty).
        ``None`` when the request failed transiently.
    """
    if source == "agrovoc":
        return _get_agrovoc_alt_labels(uri, languages)
    if source == "dbpedia":
        return _get_dbpedia_alt_labels(uri, languages)
    if source == "wikidata":
        return _get_wikidata_alt_labels(uri, languages)
    return {}


def _upstream_get_labels(uri: str, source: str, languages: list[str]) -> dict[str, str] | None:
    """Fetch multilingual labels for a URI from the appropriate upstream source.

    Returns:
        Dict of ``{lang: label}`` on success (may be empty if no labels exist).
        ``None`` when the request failed transiently (timeout, connection error)
        and the result must not be cached.
    """
    if source == "agrovoc":
        return _get_agrovoc_labels(uri, languages)
    if source == "dbpedia":
        return _get_dbpedia_labels(uri, languages)
    if source == "wikidata":
        return _get_wikidata_labels(uri, languages)
    return {}


def _get_agrovoc_labels(uri: str, languages: list[str]) -> dict[str, str] | None:
    """Fetch multilingual labels for an AGROVOC URI.

    Uses the local Oxigraph store when available; falls back to the REST API.
    Returns ``None`` on transient (non-HTTP) errors; ``{}`` when the server
    responded but found no labels (e.g. 404).
    """
    if _agrovoc_store is not None:
        return _get_agrovoc_labels_oxigraph(uri, languages, _agrovoc_store)
    reason = "still loading" if _agrovoc_loading else "store unavailable"
    logger.info("Querying AGROVOC REST API for labels (%s): %s", reason, uri)
    rest_base = _REST_ENDPOINTS["agrovoc"]
    url = f"{rest_base}/data/"
    params = {"uri": uri}
    try:
        with niquests.Session() as session:
            response = session.get(url, params=params, timeout=DEFAULT_TIMEOUT)
            response.raise_for_status()
    except niquests.exceptions.HTTPError as e:
        logger.debug("AGROVOC HTTP error for %s: %s", uri, e)
        return {}  # Definitive server response — cache as empty
    except niquests.exceptions.RequestException as e:
        logger.warning("AGROVOC data fetch failed for %s: %s", uri, e)
        return None  # Transient — do not cache
    data = _parse_json(response, uri)
    if data is None:
        return {}

    labels: dict[str, str] = {}
    for item in data.get("graph", []):
        if item.get("uri") != uri:
            continue
        for pl in item.get("prefLabel", []):
            if isinstance(pl, dict):
                lang = pl.get("lang", "")
                value = pl.get("value", "")
                if lang in languages and value:
                    labels[lang] = value
    return labels


def _get_dbpedia_labels(uri: str, languages: list[str]) -> dict[str, str] | None:
    """Fetch multilingual labels for a DBpedia URI via the Data REST API.

    Returns ``None`` on transient (non-HTTP) errors; ``{}`` when the server
    responded but found no labels (e.g. 404).
    """
    data_uri = _dbpedia_data_uri(uri)
    if data_uri is None:
        return None
    try:
        with niquests.Session() as session:
            response = session.get(data_uri, timeout=DEFAULT_TIMEOUT)
            response.raise_for_status()
    except niquests.exceptions.HTTPError as e:
        logger.debug("DBpedia HTTP error for %s: %s", uri, e)
        return {}  # Definitive server response — cache as empty
    except niquests.exceptions.RequestException as e:
        logger.warning("DBpedia data fetch failed for %s: %s", uri, e)
        return None  # Transient — do not cache
    data = _parse_json(response, uri)
    if data is None:
        return {}

    labels: dict[str, str] = {}
    resource_data = _dbpedia_resource_data(data, uri)
    for entry in resource_data.get("http://www.w3.org/2000/01/rdf-schema#label", []):
        lang = entry.get("lang", "")
        value = entry.get("value", "")
        if lang in languages and value:
            labels[lang] = value
    return labels


def _get_wikidata_labels(uri: str, languages: list[str]) -> dict[str, str] | None:
    """Fetch multilingual labels for a Wikidata item via the Wikibase REST API.

    Returns ``None`` on transient (non-HTTP) errors; ``{}`` when the server
    responded but found no labels.
    """
    qid = uri.rstrip("/").split("/")[-1]
    if not qid.startswith("Q"):
        return {}
    url = f"https://www.wikidata.org/w/rest.php/wikibase/v1/entities/items/{qid}/labels"
    try:
        response = _wikidata_get(url)
    except niquests.exceptions.HTTPError as e:
        logger.debug("Wikidata HTTP error for %s: %s", uri, e)
        return {}  # Definitive server response — cache as empty
    except niquests.exceptions.RequestException as e:
        logger.warning("Wikidata labels fetch failed for %s: %s", uri, e)
        return None  # Transient — do not cache
    data = _parse_json(response, uri)
    if data is None:
        return {}
    return {lang: data[lang] for lang in languages if lang in data}


def _get_dbpedia_alt_labels(uri: str, languages: list[str]) -> dict[str, list[str]] | None:
    """Fetch SKOS altLabels for a DBpedia URI via the Data REST API."""
    data_uri = _dbpedia_data_uri(uri)
    if data_uri is None:
        return None
    try:
        with niquests.Session() as session:
            response = session.get(data_uri, timeout=DEFAULT_TIMEOUT)
            response.raise_for_status()
    except niquests.exceptions.HTTPError:
        return {}
    except niquests.exceptions.RequestException as e:
        logger.warning("DBpedia alt labels fetch failed for %s: %s", uri, e)
        return None
    data = _parse_json(response, uri)
    if data is None:
        return {}
    alts: dict[str, list[str]] = {}
    resource_data = _dbpedia_resource_data(data, uri)
    for entry in resource_data.get("http://www.w3.org/2004/02/skos/core#altLabel", []):
        lang = entry.get("lang", "")
        value = entry.get("value", "")
        if lang in languages and value:
            alts.setdefault(lang, []).append(value)
    return alts


def _get_wikidata_alt_labels(uri: str, languages: list[str]) -> dict[str, list[str]] | None:
    """Fetch aliases for a Wikidata item via the Wikibase REST API."""
    qid = uri.rstrip("/").split("/")[-1]
    if not qid.startswith("Q"):
        return {}
    url = f"https://www.wikidata.org/w/rest.php/wikibase/v1/entities/items/{qid}/aliases"
    try:
        response = _wikidata_get(url)
    except niquests.exceptions.HTTPError:
        return {}
    except niquests.exceptions.RequestException as e:
        logger.warning("Wikidata aliases fetch failed for %s: %s", uri, e)
        return None
    data = _parse_json(response, uri)
    if data is None:
        return {}
    return {lang: data[lang] for lang in languages if lang in data and isinstance(data[lang], list)}


def _get_agrovoc_alt_labels(uri: str, languages: list[str]) -> dict[str, list[str]] | None:
    """Fetch SKOS altLabels for an AGROVOC URI.

    Uses the local Oxigraph store when available; falls back to the REST API.
    """
    if _agrovoc_store is not None:
        return _get_agrovoc_alt_labels_oxigraph(uri, languages, _agrovoc_store)
    reason = "still loading" if _agrovoc_loading else "store unavailable"
    logger.info("Querying AGROVOC REST API for alt labels (%s): %s", reason, uri)
    rest_base = _REST_ENDPOINTS["agrovoc"]
    url = f"{rest_base}/data/"
    params = {"uri": uri}
    try:
        with niquests.Session() as session:
            response = session.get(url, params=params, timeout=DEFAULT_TIMEOUT)
            response.raise_for_status()
    except niquests.exceptions.HTTPError:
        return {}
    except niquests.exceptions.RequestException as e:
        logger.warning("AGROVOC alt labels fetch failed for %s: %s", uri, e)
        return None
    data = _parse_json(response, uri)
    if data is None:
        return {}
    alts: dict[str, list[str]] = {}
    for item in data.get("graph", []):
        if item.get("uri") != uri:
            continue
        for al in item.get("altLabel", []):
            if isinstance(al, dict):
                lang = al.get("lang", "")
                value = al.get("value", "")
                if lang in languages and value:
                    alts.setdefault(lang, []).append(value)
    return alts


# ---------------------------------------------------------------------------
# Public URI classification API
# ---------------------------------------------------------------------------


def _fetch_dbpedia_document(uri: str) -> dict | None:
    """Fetch the DBpedia data-endpoint JSON document for *uri*.

    The whole document: besides *uri*'s own entry it describes linked
    resources (the labels of its broader concepts, say).  ``None`` on
    network/parse error.
    """
    data_uri = _dbpedia_data_uri(uri)
    if data_uri is None:
        return None
    try:
        with niquests.Session() as session:
            response = session.get(data_uri, timeout=DEFAULT_TIMEOUT)
            response.raise_for_status()
    except niquests.exceptions.RequestException as e:
        logger.debug("DBpedia data fetch failed for %s: %s", uri, e)
        return None
    return _parse_json(response, uri)


def _fetch_dbpedia_resource(uri: str) -> dict | None:
    """Fetch *uri*'s own entry from the DBpedia data endpoint.

    Returns the predicate -> values dict (empty when the document does not
    describe *uri*), or ``None`` on network/parse error.
    """
    data = _fetch_dbpedia_document(uri)
    return None if data is None else _dbpedia_resource_data(data, uri)


def _extract_wikidata_qid(uri: str) -> str | None:
    """Extract the Q-identifier from a Wikidata entity URI (e.g. ``Q12345``)."""
    m = re.search(r"[/:]([QP]\d+)$", uri)
    return m.group(1) if m else None


def _fetch_wikidata_entity_by_qid(qid: str) -> dict | None:
    """Fetch Wikidata entity claims for *qid* via the Wikibase Action API.

    Returns the entity dict (with a ``"claims"`` key) or ``None`` on error.
    """
    url = "https://www.wikidata.org/w/api.php"
    params: dict = {"action": "wbgetentities", "ids": qid, "props": "claims", "format": "json"}
    headers = _WIKIDATA_HEADERS
    try:
        response = _wikidata_get(url, params=params, headers=headers)
    except niquests.exceptions.RequestException as e:
        logger.debug("Wikidata entity fetch failed for %s: %s", qid, e)
        return None
    data = _parse_json(response, qid)
    if data is None:
        return None
    return (data.get("entities") or {}).get(qid)


def is_non_concept_uri(uri: str, cache_dir: Path | None = None) -> bool | None:
    """Determine whether *uri* refers to a non-concept entity.

    This is the single authoritative implementation.  It covers:

    * DBpedia list articles and disambiguation pages (URI pattern, no network).
    * DBpedia persons, geographic places, and Wikimedia meta-pages (RDF types
      fetched from the DBpedia data endpoint), and untyped places and
      buildings (coordinates, tenants, a construction date).
    * Wikidata persons, geographic places, disambiguation/list pages (P31 and
      P625 claims fetched from the Wikibase Action API).

    When *cache_dir* is provided, results are read from and written to the
    standard SKOS cache so that repeated calls (e.g. re-running the cleanup
    script) avoid redundant network requests.  Network errors (``None``) are
    never cached.

    Returns:
        ``True``  — definitely not a usable concept.
        ``False`` — appears to be a valid concept.
        ``None``  — could not determine (unsupported source or transient network error).
    """
    # Fast pattern check — no network needed
    if is_junk_uri(uri):
        return True

    # Cache key shared by both DBpedia and Wikidata type checks
    cache_path: Path | None = None
    if cache_dir is not None:
        cache_key = f"type_check:{hashlib.md5(uri.encode()).hexdigest()[:16]}"  # noqa: S324
        cache_path = _get_cache_path(cache_dir, cache_key)
        cached = _load_from_cache(cache_path)
        if cached is not None and "is_non_concept" in cached:
            return bool(cached["is_non_concept"])

    result: bool | None = None

    source = uri_to_source(uri)

    if source == "dbpedia":
        resource_data = _fetch_dbpedia_resource(uri)
        if resource_data is None:
            return None  # network error — do not remove
        result = _is_dbpedia_non_concept_resource(resource_data)

    elif source == "wikidata":
        qid = _extract_wikidata_qid(uri)
        if not qid:
            return None
        entity = _fetch_wikidata_entity_by_qid(qid)
        if entity is None:
            return None  # network error — do not remove
        result = _is_wikidata_non_concept(entity)
        if not result:
            # Secondary check: is any P31 value a subclass/instance of a blocked ancestor?
            p31_qids = _extract_p31_qids(entity)
            if p31_qids:
                p31_parents = _batch_fetch_p279(p31_qids)
                if p31_parents is None:
                    return None  # network error — do not decide, do not cache
                if p31_parents & _WIKIDATA_BLOCKED_P31_ANCESTORS:
                    result = True
                if not result:
                    p31_p31_values = _batch_fetch_p31(p31_qids)
                    if p31_p31_values is None:
                        return None
                    if p31_p31_values & _WIKIDATA_BLOCKED_P31_ANCESTORS:
                        result = True

    else:
        # agrovoc, off, gpt, etc. — cannot determine from URI alone
        return None

    if cache_path is not None and result is not None:
        _save_to_cache(cache_path, {"uri": uri, "is_non_concept": result}, cache_key=cache_key)

    return result
