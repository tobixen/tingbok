"""Sanity checks on the bundled vocabulary.yaml itself."""

from __future__ import annotations

from importlib.resources import files
from pathlib import Path

import yaml

from tingbok.cli import _condense_vocabulary

_KNOWN_KEYS = {
    "prefLabel",
    "altLabel",
    "labels",
    "broader",
    "narrower",
    "uri",
    "source_uris",
    "excluded_sources",
    "path_aliases",
}


def _concepts() -> dict:
    return yaml.safe_load(files("tingbok").joinpath("data/vocabulary.yaml").read_text(encoding="utf-8"))["concepts"]


def test_concepts_use_only_known_keys() -> None:
    """A misspelt key (``sources:`` for ``source_uris:``) is silently ignored, so refuse it."""
    unknown = {cid: sorted(set(c) - _KNOWN_KEYS) for cid, c in _concepts().items() if c and set(c) - _KNOWN_KEYS}
    assert unknown == {}


def test_source_uri_lists_are_lists() -> None:
    """An empty ``source_uris:`` header parses as None and breaks every consumer."""
    bad = [cid for cid, c in _concepts().items() if c and "source_uris" in c and not isinstance(c["source_uris"], list)]
    assert bad == []


def test_wikidata_uris_use_entity_form() -> None:
    bad = [u for c in _concepts().values() if c for u in c.get("source_uris") or [] if "wikidata.org/wiki/" in u]
    assert bad == []


def _source_of(uri: str) -> str:
    for host, name in (("dbpedia.org", "dbpedia"), ("wikidata.org", "wikidata"), ("aims.fao.org", "agrovoc")):
        if host in uri:
            return name
    return uri.split(":", 1)[0]


def test_no_excluded_source_is_also_listed() -> None:
    """Excluding a source a concept still links to reads as a contradiction."""
    bad = {
        cid: sorted(set(c.get("excluded_sources") or []) & {_source_of(u) for u in c.get("source_uris") or []})
        for cid, c in _concepts().items()
        if c
    }
    assert {k: v for k, v in bad.items() if v} == {}


def _bundled_text() -> str:
    return files("tingbok").joinpath("data/vocabulary.yaml").read_text(encoding="utf-8")


def _condensed(text: str, tmp_path: Path) -> str:
    """What ``condense-vocabulary`` makes of *text*."""
    copy = tmp_path / "vocabulary.yaml"
    copy.write_text(text, encoding="utf-8")
    assert _condense_vocabulary(copy) == 0
    return copy.read_text(encoding="utf-8")


def test_hierarchy_is_not_spelt_out_where_it_is_derived(tmp_path: Path) -> None:
    """No ``broader`` the concept id's path already gives, no ``narrower`` but ``_root``'s.

    The loader derives both (``_load_vocabulary``), so ``condense-vocabulary``
    must find nothing to rewrite: the file it would write is the file as it is.
    """
    bundled = _bundled_text()
    assert _condensed(bundled, tmp_path) == bundled


def test_the_condense_guard_catches_a_scalar_source_uris(tmp_path: Path) -> None:
    """A lone ``source_uris`` string is a rewrite too, so the guard above must see it."""
    bundled = _bundled_text()
    planted = bundled.replace(
        "    source_uris:\n    - https://dbpedia.org/resource/Herb\n",
        "    source_uris: https://dbpedia.org/resource/Herb\n",
        1,
    )
    assert planted != bundled
    assert _condensed(planted, tmp_path) != planted


def test_every_concept_reaches_a_root() -> None:
    """No orphans: each concept's broader chain (or its path prefix) ends at a ``_root`` child."""
    concepts = _concepts()
    roots = set(concepts["_root"]["narrower"])

    def parents(cid: str) -> list[str]:
        broader = (concepts.get(cid) or {}).get("broader") or []
        broader = [broader] if isinstance(broader, str) else broader
        if not broader and "/" in cid:
            broader = [cid.rsplit("/", 1)[0]]
        return broader

    def reaches(cid: str, seen: frozenset[str] = frozenset()) -> bool:
        if cid in roots:
            return True
        if cid in seen:
            return False
        return any(reaches(p, seen | {cid}) for p in parents(cid))

    orphans = sorted(c for c in concepts if not c.startswith("_") and c not in roots and not reaches(c))
    assert orphans == []


def test_narrow_curated_concepts_do_not_take_generic_ids() -> None:
    """A source path ending in .../engine or .../water must not become the boat engine or drinking water."""
    concepts = _concepts()
    for generic in ("water", "engine", "roller", "grip", "cover", "optics", "jack"):
        assert generic not in concepts, generic


def test_ambiguous_labels_are_not_used() -> None:
    concepts = _concepts()
    labels = {a.lower() for c in concepts.values() if c for alts in (c.get("altLabel") or {}).values() for a in alts}
    for ambiguous in ("dispenser", "jelly", "crispbread", "cord", "splice"):
        assert ambiguous not in labels, ambiguous


def test_thyme_is_a_herb_and_a_spice() -> None:
    """``food/spices/herb``'s ``narrower: [thyme]`` was lost to condensing; it lives on as thyme's ``broader``."""
    from tingbok.app import _load_vocabulary  # noqa: PLC0415

    concepts = _load_vocabulary(Path(str(files("tingbok").joinpath("data/vocabulary.yaml"))))
    assert "food/spices/thyme" in concepts["food/spices/herb"]["narrower"]
    assert "food/spices/thyme" in concepts["food/spices"]["narrower"]


def test_concepts_with_a_misleading_wikidata_match_exclude_it() -> None:
    """Looked up by name, these are a sovereign, a rock band and a song."""
    concepts = _concepts()
    for cid in ("ruler", "spoon", "wetsuit"):
        assert "wikidata" in concepts[cid].get("excluded_sources", []), cid


def test_everyday_goods_have_a_parent() -> None:
    """A real inventory got each of these back as a top-level category, or below an abstract class."""
    concepts = _concepts()
    parents = {
        "ruler": "tools/measuring",
        "tape-measure": "tools/measuring",
        "spoon": "kitchen-utensil",
        "wetsuit": "swimwear",
        "shuttlecock": "sports/ball-sports",
        "inflatable-toy": "games",
        "swim-ring": "sports/water-sports",
        "luggage-strap": "strap",
    }
    assert {cid: (concepts.get(cid) or {}).get("broader") for cid in parents} == parents
