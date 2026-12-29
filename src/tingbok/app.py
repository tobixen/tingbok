"""FastAPI application for tingbok."""

import asyncio
import ipaddress
import json
import logging
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Iterable, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from fastmcp import FastMCP
from fastmcp.server.providers.openapi import MCPType, RouteMap

from tingbok import __version__
from tingbok.fileutil import dump_yaml_atomically
from tingbok.lookup_warnings import record_lookup_warnings
from tingbok.models import (
    AncestorsResponse,
    HealthResponse,
    SourceInfo,
    SourcesResponse,
    UpdateStatus,
    VocabularyConcept,
    VocabularyConceptUpdateRequest,
    VocabularyResolveRequest,
    VocabularyResolveResponse,
)
from tingbok.routers import ean, skos
from tingbok.services import ean as ean_service
from tingbok.services import gpt as gpt_service
from tingbok.services import off as off_service
from tingbok.services import skos as skos_service
from tingbok.sources import SOURCES, skos_lookup_sources
from tingbok.text import number_variations
from tingbok.vocabulary_file import coerce_scalar_source_uris
from tingbok.vocabulary_migrate import base_path_for, reconcile_vocabulary

logger = logging.getLogger(__name__)

TINGBOK_BASE_URL = "https://tingbok.plann.no"

#: Root of the tingbok cache.  Set ``TINGBOK_CACHE_DIR`` to override.
_CACHE_BASE = Path(os.environ.get("TINGBOK_CACHE_DIR", str(Path.home() / ".cache" / "tingbok")))

#: Optional writable data directory for vocabulary.yaml and ean-db.json.
#: Set ``TINGBOK_DATA_DIR`` to enable git-tracked auto-commits on writes.
_DATA_BASE: Path | None = Path(os.environ["TINGBOK_DATA_DIR"]) if os.environ.get("TINGBOK_DATA_DIR") else None

#: Where the deployment's updater leaves its state.  Set
#: ``TINGBOK_UPDATE_STATUS_FILE`` on a managed host; unset everywhere else, so a
#: development checkout simply reports nothing about updates.
_UPDATE_STATUS_FILE: Path | None = (
    Path(os.environ["TINGBOK_UPDATE_STATUS_FILE"]) if os.environ.get("TINGBOK_UPDATE_STATUS_FILE") else None
)

#: The vocabulary shipped with the package; a data dir is seeded from it.
_PACKAGED_VOCABULARY_PATH: Path = Path(__file__).parent / "data" / "vocabulary.yaml"

#: Path to the runtime-writable vocabulary file.
VOCABULARY_PATH: Path = (_DATA_BASE / "vocabulary.yaml") if _DATA_BASE else _PACKAGED_VOCABULARY_PATH

#: Directory used for SKOS concept/label caches.
SKOS_CACHE_DIR: Path = _CACHE_BASE / "skos"

#: Directory used for EAN/product lookup caches.
EAN_CACHE_DIR: Path = _CACHE_BASE / "ean"

#: Path to the lookup-conflict warnings file.  Written whenever /api/lookup sees
#: sources disagree on a concept's top-level hierarchy root.
WARNINGS_PATH: Path = _CACHE_BASE / "lookup-warnings.json"

#: Runtime-writable JSON file for inventory-sourced EAN observations (category + name).
#: Lives next to vocabulary.yaml so observations persist across deployments.
EAN_OBSERVATIONS_PATH: Path = (
    (_DATA_BASE / "ean-db.json") if _DATA_BASE else Path(__file__).parent / "data" / "ean-db.json"
)

#: Unix timestamp recorded when the application finished startup (overridden by lifespan).
_startup_time: float = time.time()

#: Debounce state for git auto-commits triggered by data writes.
_pending_commit_ips: set[str] = set()
_pending_commit_task: asyncio.Task | None = None
_GIT_DEBOUNCE_SECONDS: float = float(os.environ.get("TINGBOK_GIT_DEBOUNCE_SECONDS", "10"))

vocabulary: dict[str, Any] = {}

#: Reverse map from normalised source URI to vocabulary concept_id.
#: Rebuilt whenever *vocabulary* is reloaded.  Used for cross-taxonomy URI bridging
#: so that SKOS hierarchy paths whose segments carry Wikidata URIs matching a known
#: vocabulary concept can be linked to that concept.
_vocab_uri_index: dict[str, str] = {}

#: EAN observations loaded from ean-db.json (written by PUT /api/ean/{ean}).
ean_observations: dict[str, Any] = {}

#: Auto-discovered external source URIs for concepts that have none in vocabulary.yaml.
#: Maps concept_id -> {source_name: uri}.  Populated by _discover_source_uris_background().
_discovered_source_uris: dict[str, dict[str, str]] = {}

#: Labels fetched from external sources for each concept.
#: Maps concept_id -> {lang: label}.  Populated by _fetch_labels_background().
_fetched_labels: dict[str, dict[str, str]] = {}

#: Descriptions fetched from external sources for each concept.
#: Maps concept_id -> description string.  Populated by _fetch_labels_background().
_fetched_descriptions: dict[str, str] = {}

#: Alternative labels (synonyms) fetched from external sources for each concept.
#: Maps concept_id -> {lang: [altLabel, ...]}.  Populated by _fetch_labels_background().
_fetched_alt_labels: dict[str, dict[str, list[str]]] = {}

#: Concept IDs that have already had their labels/descriptions fetched (either by the
#: background task or by an on-demand fetch in get_vocabulary_concept).
_concepts_fetched: set[str] = set()

#: Reverse label cache for cross-language concept lookup.
#: Maps (label_lower, lang) -> (concept_id, labels, alts, source_uris, broader, description, wikipedia_url)
#: Populated when step-3 SKOS lookup succeeds so subsequent non-English lookups hit this cache
#: instead of re-querying all SKOS sources.
_skos_label_cache: dict[tuple[str, str], tuple] = {}

#: Languages to fetch from external sources in the background.
_DEFAULT_FETCH_LANGUAGES: list[str] = [
    "en",
    "nb",
    "nn",
    "da",
    "sv",
    "de",
    "fr",
    "es",
    "it",
    "nl",
    "pl",
    "ru",
    "uk",
    "fi",
    "bg",
]


#: Language fallback chains for closely related languages.
#: When a SKOS lookup fails for the primary language, these languages are tried in order.
#: Covers Scandinavian variants where the same word may be indexed under a sibling code.
_LANGUAGE_FALLBACKS: dict[str, list[str]] = {
    "nb": ["no", "da", "nn", "sv"],
    "no": ["nb", "da", "nn", "sv"],
    "nn": ["nb", "no", "da", "sv"],
    "da": ["nb", "no", "nn", "sv"],
    "sv": ["da", "nb", "no", "nn"],
}


def _fallback_langs(lang: str) -> list[str]:
    """Fallback language order to try after *lang*, always ending with English.

    Lookup labels are English-derived concept ids (e.g. ``mushroom_hunting``), so
    English is the universal backstop for any language whose own index does not
    contain the (English) query string — without it, a source that only matches in
    English is silently dropped and the merged result is poorer (see
    docs/language-fallback-findings.md). English itself has no fallback.
    """
    chain = list(_LANGUAGE_FALLBACKS.get(lang, []))
    if lang != "en" and "en" not in chain:
        chain.append("en")
    return chain


#: Maps GPT top-level category labels (lowercased) to tingbok vocabulary root IDs.
_GPT_ROOT_MAPPING: dict[str, str] = {
    "animals & pet supplies": "pets",
    "apparel & accessories": "clothing",
    "arts & entertainment": "entertainment",
    "baby & toddler": "baby",
    "cameras & optics": "electronics",
    "electronics": "electronics",
    "food, beverages & tobacco": "food",
    "furniture": "furniture",
    "hardware": "hardware",
    "health & beauty": "health",
    "home & garden": "household",
    "luggage & bags": "bag",
    "media": "media",
    "office supplies": "office",
    "sporting goods": "sports",
    "toys & games": "entertainment",
    "vehicles & parts": "vehicle",
}


#: Per-commit client addresses, kept in the data checkout's .git directory.
_AUTO_COMMIT_LOG = "tingbok-auto-commits.log"
_git_commit_lock = threading.Lock()
#: How long one git command may take; startup and shutdown wait for it.
_GIT_TIMEOUT_SECONDS: float = 30


def _run_git(data_dir: Path, *args: str) -> subprocess.CompletedProcess[str]:
    """Run git in *data_dir*; raises ``subprocess.TimeoutExpired`` when it takes too long.

    Unlike ``subprocess.run``, a timeout ends git with SIGTERM, on which it
    removes its ``index.lock``; left behind, that fails every later commit.
    Its messages are in English, whatever the locale.
    """
    cmd = ["git", *args]
    with subprocess.Popen(
        cmd,
        cwd=data_dir,
        env={**os.environ, "LC_ALL": "C"},
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as proc:
        try:
            stdout, stderr = proc.communicate(timeout=_GIT_TIMEOUT_SECONDS)
        except BaseException:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
            raise
    return subprocess.CompletedProcess(cmd, proc.returncode, stdout, stderr)


def _git_commit_data(
    data_dir: Path,
    ips: frozenset[str] = frozenset(),
    files: tuple[str, ...] = ("ean-db.json", "vocabulary.yaml", base_path_for(Path("vocabulary.yaml")).name),
    message: str = "auto-commit: data update",
) -> None:
    """Stage and commit changed data files in *data_dir* using git.

    Only *files* are considered (by default ``ean-db.json``,
    ``vocabulary.yaml`` and the latter's merge base, which must not lag behind
    it in the history; see :func:`reconcile_data_dir`), and only they are
    committed, whatever else is staged; *message* gets a timestamp appended.
    Does nothing if none of them exists, none has any uncommitted changes or
    *data_dir* is not in a git checkout.  The client addresses in *ips* are
    logged to ``.git/tingbok-auto-commits.log`` rather than put in the
    (public) commit message.  Runs synchronously; call via
    ``asyncio.to_thread`` from async contexts.  Serialised, so a commit and
    its log line always pair the right sha with the right addresses.  Never
    raises for a git that is missing, fails or does not finish: that is
    logged, and *ips* go back to the pending ones, for the next commit to log.
    The changes may not have been committed then; if not, a later commit
    takes them.
    """
    with _git_commit_lock:
        try:
            _git_commit_data_locked(data_dir, ips, files, message)
        except (OSError, subprocess.SubprocessError) as exc:
            _pending_commit_ips.update(ips)
            logger.warning(
                "Git auto-commit in %s not completed (changes from %s): %s", data_dir, ",".join(sorted(ips)) or "-", exc
            )


def _git_commit_data_locked(data_dir: Path, ips: frozenset[str], files: tuple[str, ...], message: str) -> None:
    existing = [f for f in files if (data_dir / f).exists()]
    if not existing:
        return
    # -uall: an untracked directory would be listed in place of the files in it.
    status = _run_git(data_dir, "status", "--porcelain", "-z", "-uall", "--", *existing)
    if status.returncode != 0:
        in_checkout = any((d / ".git").exists() for d in (data_dir.resolve(), *data_dir.resolve().parents))
        if "not a git repository" in status.stderr and not in_checkout:
            return
        raise subprocess.SubprocessError(f"git status: {status.stderr.strip()}")
    # Each entry is "XY path".  Only what is listed is named from here on: an
    # ignored file is not, and naming one makes git refuse the whole commit.
    listed = {entry[3:].rsplit("/", 1)[-1] for entry in status.stdout.split("\0")}
    changed = [f for f in existing if f in listed]
    if not changed:
        return
    added = _run_git(data_dir, "add", "--", *changed)
    if added.returncode != 0:
        raise subprocess.SubprocessError(f"git add: {added.stderr.strip()}")
    timestamp = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    result = _run_git(
        data_dir,
        "commit",
        "-m",
        f"{message} {time.strftime('%Y-%m-%dT%H:%M:%S')}",
        "--author=tingbok <tingbok@localhost>",
        "--",
        *changed,
    )
    # Which clients made the change is worth keeping, but not in the public
    # history: it goes to a log inside the checkout's .git, and the journal.
    # A failed commit is logged too: its staged change lands in a later one.
    ip_str = ",".join(sorted(ips)) or "-"
    if result.returncode != 0:
        logger.warning("Git auto-commit failed (changes from %s): %s", ip_str, result.stderr.strip())
        sha = "commit-failed"
    else:
        sha = _run_git(data_dir, "rev-parse", "HEAD").stdout.strip()
        logger.info("Git auto-commit %s from %s", sha, ip_str)
    git_dir = _run_git(data_dir, "rev-parse", "--absolute-git-dir").stdout.strip()
    if git_dir:
        try:
            with open(Path(git_dir) / _AUTO_COMMIT_LOG, "a", encoding="utf-8") as f:
                f.write(f"{timestamp} {sha} {ip_str}\n")
        except OSError as exc:
            logger.warning("Could not log auto-commit %s from %s: %s", sha, ip_str, exc)


def _schedule_git_commit(ip: str | None = None) -> None:
    """Schedule a debounced git commit of data files.

    Each call resets the debounce timer.  The commit runs
    ``_GIT_DEBOUNCE_SECONDS`` after the last call.  Does nothing when
    ``_DATA_BASE`` is not configured.
    """
    global _pending_commit_task  # noqa: PLW0603
    if not _DATA_BASE:
        return
    if ip:
        _pending_commit_ips.add(ip)
    if _pending_commit_task is not None and not _pending_commit_task.done():
        _pending_commit_task.cancel()
    _pending_commit_task = asyncio.create_task(_do_git_commit_after_delay())


async def _do_git_commit_after_delay() -> None:
    """Coroutine: wait for the debounce window then commit."""
    await asyncio.sleep(_GIT_DEBOUNCE_SECONDS)
    ips = frozenset(_pending_commit_ips)
    _pending_commit_ips.clear()
    if _DATA_BASE:
        await asyncio.to_thread(_git_commit_data, _DATA_BASE, ips)


def _lookup_gpt_path(lookup_label: str, lang: str) -> tuple[str | None, str | None]:
    """``(gpt_uri, tingbok_path)`` for *lookup_label* in the local GPT file; ``(None, None)`` if absent.  Never raises."""
    try:
        concept = gpt_service.lookup_concept(lookup_label, lang, _CACHE_BASE)
    except Exception as exc:  # noqa: BLE001
        logger.debug("GPT lookup failed for '%s': %s", lookup_label, exc)
        return None, None
    if not concept:
        return None, None
    return concept.get("uri") or None, _gpt_path_from_parts(concept.get("path_parts", []))


def _gpt_path_from_parts(path_parts: list[str]) -> str | None:
    """Derive a tingbok hierarchy path from a GPT taxonomy path_parts list.

    The first path part is mapped to a tingbok root via ``_GPT_ROOT_MAPPING``.
    Remaining parts are lowercased with spaces replaced by underscores.
    Returns ``None`` if the root is not recognised.
    """
    if not path_parts:
        return None
    root = _GPT_ROOT_MAPPING.get(path_parts[0].lower())
    if root is None:
        return None
    rest = [p.lower().replace(" & ", "_and_").replace(" ", "_") for p in path_parts[1:]]
    return "/".join([root] + rest)


def _load_vocabulary(path: Path | None = None) -> dict[str, Any]:
    """Load the vocabulary from YAML.

    For concept IDs containing ``/``, ``broader`` is inferred from the path
    when not explicitly given (e.g. ``food/dairy`` → ``broader: [food]``).
    ``narrower`` for every concept is recomputed as the inverse of all
    ``broader`` relationships; explicit ``narrower`` entries that have no
    ``broader`` counterpart (e.g. ``_root.narrower``) are preserved as-is.
    """
    p = path or VOCABULARY_PATH
    with open(p) as f:
        data = yaml.safe_load(f)
    concepts: dict[str, Any] = data.get("concepts", {})

    # Pass 0: normalise the document's shape (see tingbok.vocabulary_file).
    coerce_scalar_source_uris(concepts)

    # Pass 1: infer ``broader`` for path-style IDs that have none.
    for concept_id, entry in concepts.items():
        if entry is None:
            continue
        if "/" in concept_id and not entry.get("broader"):
            parent = "/".join(concept_id.split("/")[:-1])
            if parent in concepts:
                entry["broader"] = [parent]

    # Pass 2: compute ``narrower`` as the inverse of all ``broader`` links.
    computed_narrower: dict[str, list[str]] = {}
    for concept_id, entry in concepts.items():
        if entry is None:
            continue
        broader = entry.get("broader") or []
        if isinstance(broader, str):
            broader = [broader]
        for b in broader:
            lst = computed_narrower.setdefault(b, [])
            if concept_id not in lst:
                lst.append(concept_id)

    for concept_id, entry in concepts.items():
        if entry is None:
            continue
        computed = computed_narrower.get(concept_id)
        if computed:
            # Replace with computed children (keeps things consistent).
            entry["narrower"] = computed
        # Otherwise keep any explicit YAML narrower (e.g. _root ordering list).

    return concepts


async def _discover_source_uris_background() -> None:
    """Discover external source URIs for vocabulary concepts with no known sources.

    Queries DBpedia and Wikidata for each concept that lacks external source URIs
    in vocabulary.yaml.  Results are stored in ``_discovered_source_uris`` and merged
    into API responses at serving time.

    Only DBpedia and Wikidata are queried (not AGROVOC — too many false positives without
    the Oxigraph local store).  Sources listed in a concept's ``excluded_sources`` are
    skipped.  Concepts that already have at least one non-tingbok URI in ``source_uris``
    are also skipped.

    Results persist only in memory; they are rebuilt from the SKOS cache on next startup.
    """
    for concept_id, data in vocabulary.items():
        # Re-check AGROVOC availability each iteration — the store may finish
        # loading in the background partway through the discovery pass.
        # AGROVOC REST API has too many false positives, so only use it when
        # the local Oxigraph store is available.
        agrovoc_available = skos_service.get_agrovoc_store(SKOS_CACHE_DIR) is not None
        skos_sources = (
            skos_lookup_sources() if agrovoc_available else tuple(n for n in skos_lookup_sources() if n != "agrovoc")
        )
        static_uris: list[str] = data.get("source_uris", [])
        excluded: set[str] = set(data.get("excluded_sources", []))

        # Skip if already has at least one non-tingbok external URI
        has_external = any(not u.startswith("https://tingbok.plann.no/") for u in static_uris)
        if has_external:
            continue

        label: str = data.get("prefLabel") or concept_id.split("/")[-1].replace("_", " ")
        discovered: dict[str, str] = {}

        for source in skos_sources:
            if source in excluded:
                continue
            try:
                concept = await asyncio.to_thread(skos_service.lookup_concept, label, "en", source, SKOS_CACHE_DIR)
                if concept and concept.get("uri"):
                    discovered[source] = concept["uri"]
            except Exception as exc:  # noqa: BLE001
                logger.debug("URI discovery failed for '%s' via %s: %s", concept_id, source, exc)

        # GPT: local taxonomy files in _CACHE_BASE/gpt/ (no network required)
        if "gpt" not in excluded:
            try:
                gpt_concept = await asyncio.to_thread(gpt_service.lookup_concept, label, "en", _CACHE_BASE)
                if gpt_concept and gpt_concept.get("uri"):
                    discovered["gpt"] = gpt_concept["uri"]
            except Exception as exc:  # noqa: BLE001
                logger.debug("GPT URI discovery failed for '%s': %s", concept_id, exc)

        # OFF: openfoodfacts package (food taxonomy only; no network calls at lookup time)
        if "off" not in excluded:
            try:
                off_concept = await asyncio.to_thread(off_service.lookup_concept, label, "en", SKOS_CACHE_DIR)
                if off_concept and off_concept.get("uri"):
                    discovered["off"] = off_concept["uri"]
            except Exception as exc:  # noqa: BLE001
                logger.debug("OFF URI discovery failed for '%s': %s", concept_id, exc)

        if discovered:
            _discovered_source_uris[concept_id] = discovered


async def _fetch_concept_labels(concept_id: str, data: dict[str, Any]) -> None:
    """Fetch labels, altLabels, and descriptions for a single vocabulary concept.

    Queries all known external source URIs for *concept_id* and merges the results
    into the module-level ``_fetched_labels``, ``_fetched_alt_labels``, and
    ``_fetched_descriptions`` dicts.  Marks the concept as done in
    ``_concepts_fetched`` on completion (even if no labels were found).

    Results are backed by the SKOS disk cache so network calls only happen on
    cache misses.
    """
    all_uris: list[str] = list(data.get("source_uris") or [])
    for uri in _discovered_source_uris.get(concept_id, {}).values():
        if uri not in all_uris:
            all_uris.append(uri)

    merged: dict[str, str] = {}
    merged_alts: dict[str, list[str]] = {}
    best_description: str | None = None

    for uri in all_uris:
        if uri.startswith(TINGBOK_BASE_URL):
            continue
        source = skos_service.uri_to_source(uri)
        if source is None:
            continue

        try:
            if source in skos_lookup_sources():
                fetched = await asyncio.to_thread(
                    skos_service.get_labels, uri, _DEFAULT_FETCH_LANGUAGES, source, SKOS_CACHE_DIR
                )
                fetched_alts = await asyncio.to_thread(
                    skos_service.get_alt_labels, uri, _DEFAULT_FETCH_LANGUAGES, source, SKOS_CACHE_DIR
                )
                desc = await asyncio.to_thread(skos_service.get_description, uri, source, "en", SKOS_CACHE_DIR)
                if desc and (best_description is None or len(desc) > len(best_description)):
                    best_description = desc
            elif source == "off":
                fetched = await asyncio.to_thread(off_service.get_labels, uri, _DEFAULT_FETCH_LANGUAGES)
                fetched_alts = await asyncio.to_thread(off_service.get_alt_labels, uri, _DEFAULT_FETCH_LANGUAGES)
            elif source == "gpt":
                fetched = await asyncio.to_thread(gpt_service.get_labels, uri, _DEFAULT_FETCH_LANGUAGES, _CACHE_BASE)
                fetched_alts = {}
            else:
                continue

            # First source wins for each language (preferred labels)
            for lang, label in fetched.items():
                if lang not in merged:
                    merged[lang] = label
            # Merge alt labels (accumulate across sources, deduplicate later)
            for lang, alts in fetched_alts.items():
                existing = merged_alts.setdefault(lang, [])
                for alt in alts:
                    if alt not in existing:
                        existing.append(alt)
        except Exception as exc:  # noqa: BLE001
            logger.debug("Label fetch failed for '%s' (%s): %s", concept_id, uri, exc)

    if merged:
        _fetched_labels[concept_id] = merged
    if merged_alts:
        _fetched_alt_labels[concept_id] = merged_alts
    if best_description:
        _fetched_descriptions[concept_id] = best_description
    _concepts_fetched.add(concept_id)


async def _fetch_labels_background() -> None:
    """Fetch labels and descriptions from source_uris for all vocabulary concepts.

    Delegates to :func:`_fetch_concept_labels` for each concept.  Results are
    rebuilt from the SKOS cache on every startup (expensive API calls only happen
    on cache misses, which are then cached for 90 days).
    """
    total = len(vocabulary)
    for i, (concept_id, data) in enumerate(vocabulary.items(), 1):
        if i % 10 == 0 or i == total:
            logger.info("Fetching labels [%d/%d]: %s", i, total, concept_id)
        await _fetch_concept_labels(concept_id, data)
    logger.info("Background label fetch complete (%d concepts)", total)


def _toggle_log_level(signum: int, frame: object) -> None:  # noqa: ARG001
    """Toggle the tingbok logger between INFO and DEBUG on SIGUSR1.

    Send ``kill -USR1 <pid>`` to enable debug logging; send it again to disable.
    The PID is available via ``systemctl show -p MainPID tingbok``.
    """
    app_logger = logging.getLogger("tingbok")
    if app_logger.level == logging.DEBUG:
        app_logger.setLevel(logging.INFO)
        logger.info("SIGUSR1: debug logging disabled. Send SIGUSR1 again to re-enable.")
    else:
        app_logger.setLevel(logging.DEBUG)
        logger.info("SIGUSR1: debug logging enabled. Send SIGUSR1 again to disable.")


def bootstrap_data_dir() -> None:
    """Seed a configured ``TINGBOK_DATA_DIR`` with the packaged vocabulary.

    Only does anything when ``TINGBOK_DATA_DIR`` is set and the file is not
    there yet.  Both entry points need it before they load: the service through
    its lifespan, and :mod:`tingbok.embedded` on first use — an embedded client
    is typically running on a host where no service ever started, so there is
    nobody else to have created the file.
    """
    if _DATA_BASE and not VOCABULARY_PATH.exists():
        _DATA_BASE.mkdir(parents=True, exist_ok=True)
        shutil.copy(_PACKAGED_VOCABULARY_PATH, VOCABULARY_PATH)
        if VOCABULARY_PATH.resolve() != _PACKAGED_VOCABULARY_PATH.resolve():
            # The base reconcile_data_dir merges from on the next upgrade.
            shutil.copy(_PACKAGED_VOCABULARY_PATH, base_path_for(VOCABULARY_PATH))
        logger.info("Bootstrapped vocabulary.yaml to %s", VOCABULARY_PATH)


def reconcile_data_dir() -> None:
    """Bring a configured ``TINGBOK_DATA_DIR`` vocabulary up to the packaged one.

    See :mod:`tingbok.vocabulary_migrate`.  Run by the service at startup only:
    it owns the file's writes, and the embedded entry point, which may share a
    host with it, stays read-only.  A data dir that is the checkout's own
    ``src/tingbok/data`` (tingbok.plann.no) is left alone.  When the data dir
    is a git checkout, the merge is committed right away with its base, in a
    commit of its own, so a restored checkout still has the base to merge
    from; the base alone is committed when only it changed (or is new).  A
    failure is logged and leaves the service to start with the data file as
    it is.
    """
    if not _DATA_BASE or not VOCABULARY_PATH.exists():
        return
    base_name = base_path_for(VOCABULARY_PATH).name
    try:
        result = reconcile_vocabulary(_PACKAGED_VOCABULARY_PATH, VOCABULARY_PATH)
    except Exception:
        logger.exception("Could not reconcile %s with the packaged vocabulary; left as it was", VOCABULARY_PATH)
        return
    if result.changed:
        logger.info(
            "Reconciled %s with the packaged vocabulary: %d added, %d updated, %d removed, %d kept as edited",
            VOCABULARY_PATH,
            len(result.added),
            len(result.updated),
            len(result.removed),
            len(result.conflicts),
        )
        _git_commit_data(
            _DATA_BASE,
            files=(VOCABULARY_PATH.name, base_name),
            message=(
                f"auto-commit: merge packaged vocabulary ({len(result.added)} added,"
                f" {len(result.updated)} updated, {len(result.removed)} removed)"
            ),
        )
    else:
        _git_commit_data(_DATA_BASE, files=(base_name,), message="auto-commit: record packaged vocabulary")


@asynccontextmanager
async def lifespan(app: FastAPI):  # noqa: ARG001
    """Load vocabulary on startup, then kick off background URI discovery and label fetching."""
    global vocabulary, ean_observations  # noqa: PLW0603

    bootstrap_data_dir()
    reconcile_data_dir()
    vocabulary = _load_vocabulary()
    global _vocab_uri_index  # noqa: PLW0603
    _vocab_uri_index = _build_vocab_uri_index(vocabulary)
    ean_observations = ean_service.load_ean_observations(EAN_OBSERVATIONS_PATH)
    skos_service.move_lookups(SKOS_CACHE_DIR)
    skos_service.load_agrovoc_background(SKOS_CACHE_DIR)
    global _startup_time  # noqa: PLW0603
    _startup_time = time.time()

    # Ensure application-level INFO+ messages appear in the journal.
    # Uvicorn configures its own loggers but leaves tingbok.* silenced at root level.
    _app_logger = logging.getLogger("tingbok")
    if not _app_logger.handlers:
        _handler = logging.StreamHandler()
        _handler.setFormatter(logging.Formatter("%(levelname)s:%(name)s:%(message)s"))
        _app_logger.addHandler(_handler)
        _app_logger.propagate = False
    _app_logger.setLevel(logging.INFO)

    signal.signal(signal.SIGUSR1, _toggle_log_level)
    logger.info("SIGUSR1 handler registered. Send 'kill -USR1 %d' to toggle debug logging.", os.getpid())

    max_age_seconds, divisor = skos_service.cache_refresh_config()
    discovery_task = asyncio.create_task(_discover_source_uris_background())
    labels_task = asyncio.create_task(_fetch_labels_background())
    refresh_task = asyncio.create_task(skos_service.cache_refresh_loop(SKOS_CACHE_DIR, max_age_seconds, divisor))
    try:
        # The MCP app mounted at /mcp owns a session manager that only exists
        # for the duration of its own lifespan; a mount does not run it, so it
        # is entered here or /mcp is dead on arrival.
        async with _mcp_app.lifespan(app):
            yield
    finally:
        for task in (discovery_task, labels_task, refresh_task):
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        # Force-commit any pending data changes before exit (don't lose the last write).
        if _DATA_BASE:
            if _pending_commit_task is not None and not _pending_commit_task.done():
                _pending_commit_task.cancel()
            await asyncio.to_thread(_git_commit_data, _DATA_BASE, frozenset(_pending_commit_ips))
            _pending_commit_ips.clear()


app = FastAPI(
    title="tingbok",
    description="Product and category lookup service",
    version=__version__,
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(RequestValidationError)
async def _log_validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
    """Log the full validation error detail before returning 422."""
    logger.warning("422 validation error on %s %s: %s", request.method, request.url.path, exc.errors())
    return JSONResponse(status_code=422, content={"detail": exc.errors()})


app.include_router(skos.router, prefix="/api/skos", tags=["skos"])
app.include_router(ean.router, prefix="/api/ean", tags=["ean"])


@app.get("/", include_in_schema=False)
async def root(request: Request):
    """Root endpoint — returns HTML or JSON depending on Accept header."""
    accept = request.headers.get("accept", "")
    info = {
        "service": "tingbok",
        "version": __version__,
        "description": "Product and category lookup service for domestic inventory systems",
        "github": "https://github.com/tobixen/tingbok",
        "api_docs": f"{TINGBOK_BASE_URL}/docs",
    }
    if "text/html" in accept:
        html = f"""<!DOCTYPE html>
<html lang="en">
<head><meta charset="utf-8"><title>tingbok</title></head>
<body>
<h1>tingbok {__version__}</h1>
<p>Product and category lookup service for domestic inventory systems.</p>
<ul>
  <li><a href="https://github.com/tobixen/tingbok">GitHub repository</a></li>
  <li><a href="/docs">API documentation</a></li>
  <li><a href="/health">Health check</a></li>
</ul>
</body>
</html>"""
        return HTMLResponse(content=html)
    return JSONResponse(content=info)


def _oldest_cache_entry_age_days(*cache_dirs: Path) -> float | None:
    """Return age in days of the oldest (least recently used) entry across *cache_dirs*.

    Scans all ``*.json`` files (excluding ``_not_found.json``) and picks the
    smallest ``_last_accessed`` / ``_cached_at`` timestamp.  Returns ``None``
    if no cache files exist.
    """
    oldest_ts: float | None = None
    for cache_dir in cache_dirs:
        if not cache_dir.exists():
            continue
        for path in cache_dir.rglob("*.json"):
            if path.name.startswith("_"):
                continue
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except Exception:  # noqa: BLE001
                continue
            ts = data.get("_last_accessed") or data.get("_cached_at")
            if ts is not None:
                if oldest_ts is None or ts < oldest_ts:
                    oldest_ts = ts
    if oldest_ts is None:
        return None
    return (time.time() - oldest_ts) / 86400


#: Lazy-built index for EAN category normalisation: normalised label → concept_id.
#: Rebuilt whenever the vocabulary changes.  ``None`` means not yet built.
_category_index: dict[str, str] | None = None


def _build_category_index() -> dict[str, str]:
    """Build a case-insensitive label → concept_id lookup from the loaded vocabulary.

    Covers prefLabels, static altLabels, the final path segment of each concept
    ID (e.g. "caviar" → "food/caviar"), and translated-root paths: for every
    path concept like ``food/baking``, altLabels of the root concept (e.g. "mat"
    for "food") are combined with the rest of the path to add entries such as
    "mat/baking" → "food/baking".
    """
    index: dict[str, str] = {}
    for concept_id, data in vocabulary.items():
        if data is None:
            continue
        # Exact concept ID
        index[concept_id.lower()] = concept_id
        # Last path segment (e.g. "caviar" for "food/caviar")
        segment = concept_id.split("/")[-1].lower().replace("_", " ")
        index.setdefault(segment, concept_id)
        # prefLabel
        pref = data.get("prefLabel", "")
        if pref:
            index.setdefault(pref.lower(), concept_id)
        # Static altLabels
        for alts in (data.get("altLabel") or {}).values():
            for alt in alts:
                index.setdefault(alt.lower(), concept_id)

    # Second pass: add translated-root path entries for path-style concept IDs.
    # E.g. "mat" is the nb altLabel of "food", so index "mat/baking" → "food/baking".
    for concept_id, data in vocabulary.items():
        if data is None or "/" not in concept_id:
            continue
        root, rest = concept_id.split("/", 1)
        root_data = vocabulary.get(root)
        if root_data is None:
            continue
        for alts in (root_data.get("altLabel") or {}).values():
            for alt in alts:
                index.setdefault(f"{alt.lower()}/{rest}", concept_id)

    return index


def _normalize_ean_categories(categories: list[str]) -> list[str]:
    """Normalize raw EAN category strings against the vocabulary.

    Each category is matched (case-insensitively) against vocabulary concept
    IDs, prefLabels, altLabels, and path-segment aliases.  Matched categories
    are replaced with the canonical concept ID; unmatched ones are kept as-is.
    """
    global _category_index  # noqa: PLW0603
    if not vocabulary:
        return categories
    if _category_index is None:
        _category_index = _build_category_index()
    result: list[str] = []
    for cat in categories:
        normalized = _category_index.get(cat.lower().strip())
        result.append(normalized if normalized is not None else cat)
    return result


def _update_is_overdue(update: UpdateStatus) -> bool:
    """True when the updater should have run again by now and has not.

    The recorded failures only cover steps that got far enough to report.  A
    run killed before that — no network for the fetch, a stopped timer, a unit
    that will not start — leaves the last good status in place, where it reads
    as health.  An attempt timestamp that has stopped advancing is the only
    evidence left.
    """
    if update.stale_after_seconds is None or update.last_attempt is None:
        return False
    try:
        last = datetime.fromisoformat(update.last_attempt)
    except ValueError:
        logger.warning("unparseable last_attempt in update status: %r", update.last_attempt)
        return False
    if last.tzinfo is None:
        last = last.astimezone()
    return (datetime.now().astimezone() - last).total_seconds() > update.stale_after_seconds


def _read_update_status() -> UpdateStatus | None:
    """Read the updater's state file, or None if there is nothing to report.

    Everything here is best-effort: the file is written by a systemd unit that
    may be midway through rewriting it, and an unreadable or half-written file
    must never be the reason /health stops answering.
    """
    if _UPDATE_STATUS_FILE is None:
        return None
    try:
        return UpdateStatus.model_validate_json(_UPDATE_STATUS_FILE.read_bytes())
    except (OSError, ValueError):
        logger.warning("could not read update status from %s", _UPDATE_STATUS_FILE, exc_info=True)
        return None


def _unwritable_data_paths() -> list[str]:
    """Paths the service must be able to write but cannot.

    ``ean-db.json`` and ``vocabulary.yaml`` are replaced by rename, and git
    (the service's auto-commit and the updater's merges) replaces files the
    same way, so the directory must be writable or every PUT fails.  The files
    themselves are checked too: the rename no longer needs them, but a data
    file owned by someone else means a git command was run as root in the
    checkout, which is the mistake that broke every PUT for a month and should
    not go unnoticed again.
    """
    candidates = [EAN_OBSERVATIONS_PATH.parent]
    candidates += [p for p in (EAN_OBSERVATIONS_PATH, VOCABULARY_PATH) if p.exists()]
    return [str(p) for p in dict.fromkeys(candidates) if not os.access(p, os.W_OK)]


def _is_loopback_client(client_host: str | None) -> bool:
    """Is *client_host* an IPv4 loopback peer, and so entitled to the extra detail?

    Compared as an address rather than against string literals, so the mapped
    form a dual-stack listener reports (``::ffff:127.0.0.1``) counts as the
    loopback it is.

    ``::1`` deliberately does not.  uvicorn's proxy-header middleware defaults
    to trusting the IPv4 literal ``127.0.0.1``, so a proxy that reaches uvicorn
    over IPv6 loopback is not trusted, its ``X-Forwarded-For`` is ignored, and
    every request from the internet arrives here as ``::1`` — which is the leak
    this gate exists to prevent, wearing a different address.  A direct IPv6
    loopback request loses the block as a result; that is the safe direction,
    and DEPLOYMENT.md says so.

    ``None`` is legal in ASGI (uvicorn reports it for a unix socket) and fails
    closed like anything else unrecognised.
    """
    if client_host is None:
        return False
    try:
        address = ipaddress.ip_address(client_host)
    except ValueError:
        return False
    if (mapped := getattr(address, "ipv4_mapped", None)) is not None:
        address = mapped
    return address.version == 4 and address.is_loopback


@app.get("/health", response_model=HealthResponse)
async def health(request: Request):
    """Liveness check."""
    result = HealthResponse(
        version=__version__,
        uptime_seconds=time.time() - _startup_time,
        vocabulary_concepts=len(vocabulary),
        vocabulary_concepts_enriched=len(_concepts_fetched),
    )
    is_local = _is_loopback_client(request.client.host if request.client else None)

    result.update = _read_update_status()
    if result.update is None and _UPDATE_STATUS_FILE is not None and _UPDATE_STATUS_FILE.exists():
        # There and unusable — truncated, corrupt, or readable by nobody.  The
        # channel this endpoint reports through is broken, which is not the
        # same answer as "no managed deployment" even though both carry no
        # update block.  A file that is merely absent is left quiet: that is
        # what a host looks like before the updater's first run.
        result.status = "degraded"
    if result.update is not None:
        if (
            result.update.install_failures > 0
            or result.update.venv_rev != result.update.repo_rev
            or _update_is_overdue(result.update)
        ):
            # The service answers fine; it is the deployment that is stuck.
            result.status = "degraded"
        if not is_local:
            # A monitor needs the verdict, the failure counter and the
            # timestamps.  The rest is free reconnaissance: pip and git quote
            # filesystem paths in their errors (what the paths block below is
            # withheld for), the revisions are commit SHAs of a private
            # checkout, and the stage names the deploy step that broke.
            result.update = UpdateStatus(
                install_failures=result.update.install_failures,
                last_attempt=result.update.last_attempt,
                last_success=result.update.last_success,
            )

    unwritable = _unwritable_data_paths()
    result.data_writable = not unwritable
    if unwritable:
        logger.warning("data paths not writable: %s", ", ".join(unwritable))
        result.status = "degraded"
        if is_local:
            result.unwritable_paths = unwritable

    if is_local:
        result.paths = {
            "vocabulary": str(VOCABULARY_PATH),
            "ean_db": str(EAN_OBSERVATIONS_PATH),
            "skos_cache": str(SKOS_CACHE_DIR),
            "lookup_cache": str(skos_service.lookup_cache_dir(SKOS_CACHE_DIR)),
            "ean_cache": str(EAN_CACHE_DIR),
            "module": str(Path(__file__)),
            "executable": sys.executable,
            **({"data_dir": str(_DATA_BASE)} if _DATA_BASE else {}),
        }
        result.cache_oldest_entry_age_days = _oldest_cache_entry_age_days(
            SKOS_CACHE_DIR, SKOS_CACHE_DIR.with_name("lookup"), EAN_CACHE_DIR
        )
        if skos_service._next_refresh_at is not None:
            result.cache_next_refresh_in_seconds = max(0.0, skos_service._next_refresh_at - time.time())
    return result


def _normalise_uri(uri: str) -> str:
    """Normalise a source URI: upgrade http:// to https:// for known HTTPS hosts."""
    if uri.startswith("http://"):
        # All major LOD hubs serve over HTTPS; normalise unconditionally.
        return "https://" + uri[7:]
    return uri


def _build_vocab_uri_index(vocab: dict[str, Any]) -> dict[str, str]:
    """Build a reverse map from normalised source URI to vocabulary concept_id."""
    idx: dict[str, str] = {}
    for concept_id, vdata in vocab.items():
        for uri in vdata.get("source_uris") or []:
            n = _normalise_uri(uri)
            if n and n not in idx:
                idx[n] = concept_id
    return idx


def _normalise_self_id(concept_id: str) -> str:
    """Normalise a concept ID for self-reference comparison.

    Folds case, unifies separators and strips a trailing plural ``s`` from the
    final path segment, so that ``rope``/``Rope``/``ropes`` and
    ``lentil``/``lentils`` all compare equal.  Used only to decide whether a
    candidate broader entry is really the concept itself under trivial spelling
    variation — a concept must never be its own ancestor.
    """
    folded = concept_id.casefold().replace("_", " ").replace("-", " ").strip()
    segments = folded.split("/")
    last = segments[-1]
    if len(last) > 3 and last.endswith("s"):
        segments[-1] = last[:-1]
    return "/".join(segments)


def _build_broader_from_paths(
    all_paths: list[str],
    uri_map: dict[str, str],
    uri_index: dict[str, str],
    self_ids: set[str],
    fallback_concept_id: str | None = None,
) -> list[str]:
    """Build a broader list from SKOS hierarchy paths and URI map.

    Args:
        all_paths: Hierarchy paths from build_hierarchy_paths (combined across sources).
        uri_map: Maps path-segment keys to source URIs (combined across sources).
        uri_index: Maps normalised source URIs to concept IDs for bridging.
        self_ids: Concept IDs to exclude — prevents self-referential broader entries.
            Matching is normalisation-aware (case-, separator- and plural-insensitive)
            so a concept never becomes its own ancestor via a spelling variant such as
            ``rope`` -> ``Rope`` or ``lentil`` -> ``lentils``.
        fallback_concept_id: When all_paths is empty and this has a "/", its parent
            path is used as the sole broader entry.
    """
    self_norms = {_normalise_self_id(s) for s in self_ids}

    def _is_self(candidate: str) -> bool:
        return _normalise_self_id(candidate) in self_norms

    def _parent_id(parent_path: str) -> str:
        return _segment_id(parent_path, uri_map, uri_index)

    # Direct parents only, as slug ids: a parent's own ancestry is its own
    # concept's business (a stub in a resolve response, a lookup of its own).
    broader: list[str] = []
    for p in all_paths:
        parent = "/".join(p.split("/")[:-1])
        if not parent:
            continue
        parent_id = _parent_id(parent)
        if parent_id not in broader and not _is_self(parent_id):
            broader.append(parent_id)

    if not broader and fallback_concept_id and "/" in fallback_concept_id:
        parent_id = _parent_id("/".join(fallback_concept_id.split("/")[:-1]))
        if not _is_self(parent_id):
            broader.append(parent_id)

    return broader


def _off_concept_id(uri: str) -> str:
    """Concept ID for an OFF node not in the vocabulary: ``off:en:canned-tomatoes`` → ``canned-tomatoes``.

    When that id is taken by a vocabulary concept which does not declare the
    OFF URI, the two are not assumed to be the same thing, and the stub keeps
    the language prefix (``en:canned-tomatoes``) instead.
    """
    node_id = uri.removeprefix("off:")
    short = node_id.split(":", 1)[-1]
    return node_id if short in vocabulary else short


def _off_known_to_vocabulary(uri: str) -> bool:
    """Whether an OFF node is a vocabulary concept: one that lists it in ``source_uris``."""
    return uri in _vocab_uri_index


def _lookup_off(
    lookup_label: str, lang: str, allow_download: bool = True
) -> tuple[dict[str, Any] | None, dict[str, dict[str, Any]]]:
    """Look *lookup_label* up in OFF and walk its parents into the vocabulary.

    Returns ``(off_concept, graph)``; *graph* is :func:`off_service.broader_graph`
    bridged at vocabulary concepts, empty when OFF has no route into the
    vocabulary.  Never raises.
    """
    try:
        off_concept = off_service.lookup_concept(lookup_label, lang, SKOS_CACHE_DIR, allow_download=allow_download)
        if not off_concept or not off_concept.get("uri"):
            return None, {}
        graph = off_service.broader_graph(
            off_concept["uri"], _off_known_to_vocabulary, lang, allow_download=allow_download
        )
        return off_concept, graph
    except Exception as exc:  # noqa: BLE001
        logger.debug("OFF lookup failed for '%s': %s", lookup_label, exc)
        return None, {}


def _off_broader(uri: str, graph: dict[str, dict[str, Any]], uri_to_id: dict[str, str], self_id: str) -> list[str]:
    """Concept IDs of the OFF parents of *uri* in *graph*, mapped through *uri_to_id*.

    OFF lists both a node's parent and that parent's ancestors as parents
    (en:canned-tomatoes has en:canned-tomato-products *and* en:tomatoes); a
    parent that is a vocabulary ancestor of another parent is dropped.
    """
    broader: list[str] = []
    for parent_uri in graph.get(uri, {}).get("broader", []):
        parent_id = uri_to_id.get(parent_uri) or _off_concept_id(parent_uri)
        if parent_id != self_id and parent_id not in broader:
            broader.append(parent_id)
    return _drop_implied_parents(broader)


def _off_vocabulary_broader(uri: str, graph: dict[str, dict[str, Any]], self_id: str) -> list[str]:
    """The nearest vocabulary concepts above *uri* in an OFF *graph*, skipping OFF-only nodes.

    For responses that cannot carry stub concepts (``GET /api/lookup``): every
    id returned is one the client can fetch.
    """
    found: list[str] = []
    seen: set[str] = set()
    pending = list(graph.get(uri, {}).get("broader", []))
    while pending:
        parent_uri = pending.pop(0)
        if parent_uri in seen:
            continue
        seen.add(parent_uri)
        parent_id = _vocab_uri_index.get(parent_uri)
        if parent_id:
            if parent_id != self_id and parent_id not in found:
                found.append(parent_id)
        else:
            pending.extend(graph.get(parent_uri, {}).get("broader", []))
    return _drop_implied_parents(found)


_NON_INVENTORY_ROOTS = frozenset({"organisms"})


def _inventory_roots() -> set[str]:
    """The roots an inventory hierarchy may hang from: top-level vocabulary concepts and mapped source roots."""
    root = vocabulary.get("_root") or {}
    narrower = root.get("narrower", []) if isinstance(root, dict) else getattr(root, "narrower", [])
    # Roots the curated sources map their top levels to (GPT, AGROVOC) count too:
    # product taxonomies, not upper ontologies.  AGROVOC's "organisms" is biology
    # (species and genera), not something an inventory hangs things from.
    mapped = set(_GPT_ROOT_MAPPING.values())
    for source_map in skos_service.ROOT_MAPPING.values():
        mapped.update(v for v in source_map.values() if v not in _NON_INVENTORY_ROOTS)
    return set(narrower or []) | mapped


def _relevant_skos(
    all_paths: list[str], uri_map: dict[str, str], uri_index: dict[str, str] | None = None
) -> tuple[list[str], dict[str, str]]:
    """Keep the SKOS hierarchy paths that are meaningful in an inventory.

    Wikidata in particular climbs into upper ontologies (``entity_(bfo)/…``,
    ``good/s/commodity/…``, ``particular/endurant/…``) that mean nothing in an
    inventory.  A path is kept whole when its root is an inventory root.  A path
    that is not is cut at its deepest segment whose URI bridges into the
    vocabulary (*uri_index*), and kept from there: ``entity/…/oil/cooking_oil/
    walnut_oil`` with Q427457 on ``cooking_oil`` becomes ``cooking-oil/walnut_oil``.
    A path with neither is dropped.  The returned uri map is keyed by the kept
    paths' prefixes.
    """
    index = _vocab_uri_index if uri_index is None else uri_index
    roots = _inventory_roots()
    paths: list[str] = []
    segs: dict[str, str] = {}

    def _keep(new_parts: list[str], old_parts: list[str], offset: int) -> None:
        path = "/".join(new_parts)
        if path not in paths:
            paths.append(path)
        for j in range(offset + 1, len(old_parts) + 1):
            old_key = "/".join(old_parts[:j])
            if old_key in uri_map:
                segs["/".join(new_parts[: len(new_parts) - (len(old_parts) - j)])] = uri_map[old_key]

    for path in all_paths:
        parts = path.split("/")
        if parts[0] in roots:
            _keep(parts, parts, 0)
            continue
        for i in range(len(parts) - 1, 0, -1):
            seg_uri = uri_map.get("/".join(parts[:i]))
            bridged = index.get(_normalise_uri(seg_uri)) if seg_uri else None
            if bridged:
                new_parts = [bridged, *parts[i:]]
                segs[bridged] = seg_uri
                _keep(new_parts, parts, i)
                break
    return paths, segs


def _segment_id(prefix: str, uri_map: dict[str, str], uri_index: dict[str, str]) -> str:
    """Concept id of one path prefix: the concept its URI bridges to, else its slug id."""
    seg_uri = uri_map.get(prefix)
    bridged = uri_index.get(_normalise_uri(seg_uri)) if seg_uri else None
    return bridged or _slug_id(prefix, seg_uri)


def _english_label(labels: dict[str, str]) -> str:
    """The English label in *labels*, made fit to be a path segment; ``""`` when there is none.

    Concept ids are English, like the vocabulary's, so a label in another
    language is never what an id is made from when an English one exists.
    """
    return labels.get("en", "").replace("/", " ").strip()


def _with_leaf(path: str, leaf: str) -> str:
    """*path* with its last segment replaced by *leaf*."""
    return "/".join([*path.split("/")[:-1], leaf])


#: How many segment label fetches one resolve runs at a time.
_ENGLISH_LABEL_FETCHES = 8


async def _english_labels_by_uri(uris: list[str], cache_dir: Path) -> dict[str, str]:
    """The English label of each SKOS URI in *uris*, for naming path segments; ``""`` when there is none.

    Fetched once per URI for the whole request, side by side, at most
    ``_ENGLISH_LABEL_FETCHES`` at a time.  A URI a vocabulary concept lists is
    named after that concept's id, without a fetch.  A fetch that fails gives
    the labels already cached (a lookup caches them), else ``""``, so within one
    request every path through a URI is named alike.
    """
    english: dict[str, str] = {}
    limit = asyncio.Semaphore(_ENGLISH_LABEL_FETCHES)
    lookup_sources = skos_lookup_sources()

    async def _fetch(uri: str) -> None:
        vocabulary_id = _vocab_uri_index.get(_normalise_uri(uri))
        if vocabulary_id:
            english[uri] = vocabulary_id.rsplit("/", 1)[-1]
            return
        source = skos_service.uri_to_source(uri)
        if source not in lookup_sources:
            return
        async with limit:
            try:
                labels = await asyncio.to_thread(
                    skos_service.get_labels, uri, _DEFAULT_FETCH_LANGUAGES, source, cache_dir
                )
            except Exception as exc:  # noqa: BLE001
                logger.debug("Segment label fetch failed for %s: %s", uri, exc)
                labels = {}
        english[uri] = _english_label(labels)

    await asyncio.gather(*(_fetch(uri) for uri in dict.fromkeys(uris)))
    return english


def _english_segment_paths(
    paths: list[str], uri_map: dict[str, str], english: dict[str, str], uri_index: dict[str, str]
) -> tuple[list[str], dict[str, str]]:
    """*paths* with every segment that has an English label in *english* (by URI) renamed after it.

    ``build_hierarchy_paths`` builds paths out of labels in the lookup
    language, so for a German lookup the segments, and the stub ids made from
    them, are German.  A renamed segment is normalised the way that function
    normalises its own; a segment whose source has no English label, or no URI,
    keeps its own spelling.  The returned uri map is keyed by the renamed
    prefixes.  When two URIs end up at the same prefix, one that bridges into
    *uri_index* wins over one that does not, else the first.
    """

    def _bridges(uri: str) -> bool:
        return bool(uri_index.get(_normalise_uri(uri)))

    new_paths: list[str] = []
    new_map: dict[str, str] = {}
    for path in paths:
        new_prefix = ""
        parts = path.split("/")
        for i in range(1, len(parts) + 1):
            seg_uri = uri_map.get("/".join(parts[:i]))
            en = english.get(seg_uri, "") if seg_uri else ""
            segment = skos_service.normalize_label(en) if en else parts[i - 1]
            new_prefix = f"{new_prefix}/{segment}" if new_prefix else segment
            if seg_uri:
                held = new_map.get(new_prefix)
                if held is None or (held != seg_uri and _bridges(seg_uri) and not _bridges(held)):
                    new_map[new_prefix] = seg_uri
        if new_prefix not in new_paths:
            new_paths.append(new_prefix)
    return new_paths, new_map


def _nearest_vocabulary_ancestors(paths: list[str], uri_map: dict[str, str], self_ids: set[str]) -> list[str]:
    """For each path, the deepest proper prefix that is a vocabulary concept."""
    found: list[str] = []
    for path in paths:
        parts = path.split("/")
        for i in range(len(parts) - 1, 0, -1):
            cid = _segment_id("/".join(parts[:i]), uri_map, _vocab_uri_index)
            if cid in vocabulary and not cid.startswith("_"):
                if cid not in found and cid not in self_ids:
                    found.append(cid)
                break
    return found


def _union_broader(*parent_lists: list[str]) -> list[str]:
    """All parents from every source, in order, without duplicates or implied ancestors."""
    merged: list[str] = []
    for parents in parent_lists:
        for p in parents:
            if p not in merged:
                merged.append(p)
    return _drop_implied_parents(merged)


def _drop_implied_parents(broader: list[str]) -> list[str]:
    """Drop parents that are vocabulary ancestors of another parent in *broader*."""
    implied = {a for p in broader if p in vocabulary for a in ancestors_of(p, vocabulary)}
    return [p for p in broader if p not in implied]


def _add_off_graph_concepts(
    start_uri: str,
    graph: dict[str, dict[str, Any]],
    uri_to_id: dict[str, str],
    concepts: dict[str, VocabularyConcept],
    lang: str,
) -> None:
    """Add the concepts above *start_uri* in an OFF *graph* to a resolve response.

    Vocabulary concepts (the bridges) come with their vocabulary ancestors;
    OFF nodes between the start and the bridges become stubs carrying their
    ``off:`` URI, so the client gets an unbroken chain.
    """
    for uri, node in graph.items():
        if uri == start_uri:
            continue
        concept_id = uri_to_id.get(uri) or _off_concept_id(uri)
        if concept_id in vocabulary:
            _collect_with_ancestors(concept_id, concepts)
        elif concept_id not in concepts:
            concepts[concept_id] = VocabularyConcept(
                id=concept_id,
                prefLabel=node["label"],
                broader=_off_broader(uri, graph, uri_to_id, concept_id),
                narrower=[],
                uri=f"{TINGBOK_BASE_URL}/api/vocabulary/{concept_id}",
                source_uris=[uri],
                labels={lang: node["label"]},
            )


_slug_index_cache: tuple[int, int, int, dict[str, list[str]]] | None = None


def _vocab_slug_index() -> dict[str, list[str]]:
    """Vocabulary ids by normalised last segment: ``nut`` → ``["food/nuts", "hardware/nut"]``."""
    global _slug_index_cache  # noqa: PLW0603
    # _vocab_uri_index is rebuilt, as a new dict, wherever the vocabulary changes
    key = (id(vocabulary), len(vocabulary), id(_vocab_uri_index))
    if _slug_index_cache is None or _slug_index_cache[:3] != key:
        index: dict[str, list[str]] = {}
        for cid in vocabulary:
            if cid.startswith("_"):
                continue
            index.setdefault(_normalise_self_id(cid.split("/")[-1]), []).append(cid)
        _slug_index_cache = (*key, index)
    return _slug_index_cache[3]


def _slug_id(path_seg: str, uri: str | None) -> str:
    """Concept id for a SKOS hierarchy path segment: a slug, prefixed only to avoid a collision.

    * A segment whose URI a vocabulary concept lists *is* that concept.
    * Otherwise the id is the slug of the last segment (``…/cooking_oil`` →
      ``cooking-oil``), so the same concept gets the same id whichever path
      reached it, and the deep ontology path never becomes part of an id.
    * When the slug names a vocabulary concept, it is that concept if the
      vocabulary id is unprefixed or shares the segment's root (``food/…/nut``
      → ``food/nuts``).  If it only matches concepts under other roots, the
      segment's root is kept to tell them apart (``tools/…/nut`` → ``tools/nut``,
      not ``hardware/nut``).
    """
    if uri:
        bridged = _vocab_uri_index.get(_normalise_uri(uri))
        if bridged:
            return bridged
    parts = path_seg.split("/")
    slug = parts[-1].replace("_", "-").replace(" ", "-").lower()
    if len(parts) == 1:
        return slug
    root = parts[0]
    matches = _vocab_slug_index().get(_normalise_self_id(slug), [])
    for cid in matches:
        if "/" not in cid or cid.split("/", 1)[0] == root:
            return cid
    return f"{root}/{slug}" if matches else slug


def _build_source_uris(concept_id: str, data: dict[str, Any]) -> list[str]:
    """Build the full source_uris list for a concept.

    Combines static URIs from vocabulary.yaml with auto-discovered URIs.
    The canonical tingbok self-URI is exposed via the separate ``uri`` field
    and is excluded from ``source_uris`` to avoid redundancy.
    All http:// URIs are normalised to https://.
    """
    self_uri = f"{TINGBOK_BASE_URL}/api/vocabulary/{concept_id}"
    source_uris: list[str] = [_normalise_uri(u) for u in data.get("source_uris", []) if u != self_uri]
    # Merge in any auto-discovered URIs (values only; skip if already present)
    for uri in _discovered_source_uris.get(concept_id, {}).values():
        uri = _normalise_uri(uri)
        if uri not in source_uris and uri != self_uri:
            source_uris.append(uri)
    return source_uris


def _build_alt_labels(concept_id: str, data: dict[str, Any]) -> dict[str, list[str]]:
    """Build merged altLabels for a concept.

    Source-fetched synonyms are added to the static altLabel entries from
    vocabulary.yaml.  Duplicates (case-sensitive) and values that duplicate the
    prefLabel for that language are removed.
    """
    pref_label: str = data.get("prefLabel", concept_id)
    static: dict[str, list[str]] = data.get("altLabel") or {}
    fetched: dict[str, list[str]] = _fetched_alt_labels.get(concept_id) or {}

    merged: dict[str, list[str]] = {}
    all_langs = set(static) | set(fetched)
    for lang in all_langs:
        seen: set[str] = set()
        result: list[str] = []
        for alt in list(static.get(lang, [])) + list(fetched.get(lang, [])):
            if alt not in seen and alt != pref_label:
                seen.add(alt)
                result.append(alt)
        if result:
            merged[lang] = result
    return merged


def _build_labels(concept_id: str, data: dict[str, Any]) -> dict[str, str]:
    """Build the merged labels for a concept.

    Source-fetched labels provide the base.  ``prefLabel`` is treated as the
    canonical English label and overrides any source-fetched ``en`` value.
    Explicit ``labels:`` entries in vocabulary.yaml override everything.
    """
    merged = dict(_fetched_labels.get(concept_id, {}))
    if "prefLabel" in data:
        merged["en"] = data["prefLabel"]
    merged.update(data.get("labels", {}))
    return merged


def _build_description(concept_id: str, data: dict[str, Any]) -> str | None:
    """Return the description for a concept.

    Prefers the static description from vocabulary.yaml; falls back to the
    longest description fetched from external sources.
    """
    return data.get("description") or _fetched_descriptions.get(concept_id)


@app.get("/api/vocabulary")
async def get_vocabulary() -> dict[str, VocabularyConcept]:
    """Return the full vocabulary.

    Returns 503 with a ``Retry-After`` header when the background label-fetch
    task has not yet processed all concepts, to avoid silently returning
    incomplete data.  Use ``GET /api/vocabulary/{concept_id}`` for individual
    concepts — that endpoint fetches labels on-demand.
    """
    from fastapi import HTTPException

    if len(_concepts_fetched) < len(vocabulary):
        remaining = len(vocabulary) - len(_concepts_fetched)
        raise HTTPException(
            status_code=503,
            detail=f"Vocabulary enrichment in progress ({remaining} concepts remaining); retry shortly.",
            headers={"Retry-After": "10"},
        )
    return {concept_id: _vocabulary_concept_from_data(concept_id, data) for concept_id, data in vocabulary.items()}


def _build_source_paths(data: dict[str, Any]) -> dict[str, str]:
    """Compute source-specific hierarchy paths for a vocabulary concept.

    Currently handles GPT: for each ``gpt:{id}`` URI found in ``source_uris``,
    looks up the GPT taxonomy to get the full path_parts and normalises them
    via :func:`_gpt_path_from_parts`.  Other sources may be added here later.
    """
    paths: dict[str, str] = {}
    for uri in data.get("source_uris", []):
        if not uri.startswith("gpt:"):
            continue
        gpt_concept = gpt_service.lookup_by_uri(uri, "en", _CACHE_BASE)
        if gpt_concept:
            gpt_path = _gpt_path_from_parts(gpt_concept.get("path_parts", []))
            if gpt_path:
                paths["gpt"] = gpt_path
    return paths


def _vocabulary_concept_from_data(concept_id: str, data: dict[str, Any]) -> VocabularyConcept:
    """Build a VocabularyConcept from a vocabulary.yaml entry."""
    broader = data.get("broader", [])
    if isinstance(broader, str):
        broader = [broader]
    return VocabularyConcept(
        id=concept_id,
        prefLabel=data.get("prefLabel", concept_id),
        altLabel=_build_alt_labels(concept_id, data),
        broader=broader,
        narrower=data.get("narrower", []),
        uri=f"{TINGBOK_BASE_URL}/api/vocabulary/{concept_id}",
        source_uris=_build_source_uris(concept_id, data),
        excluded_sources=data.get("excluded_sources", []),
        labels=_build_labels(concept_id, data),
        description=_build_description(concept_id, data),
        wikipediaUrl=data.get("wikipediaUrl"),
        source_paths=_build_source_paths(data),
        path_aliases=data.get("path_aliases") or {},
    )


def _separator_variants(label: str) -> list[str]:
    """Return separator variants of *label* with spaces, underscores, and dashes substituted.

    Normalises to spaces first, then generates underscore and dash forms.
    The original label is excluded from the result.
    """
    spaced = label.replace("_", " ").replace("-", " ")
    candidates = [spaced, spaced.replace(" ", "_"), spaced.replace(" ", "-")]
    return [v for v in dict.fromkeys(candidates) if v != label]


def _best_vocabulary_anchored_path(paths: list[str], vocab: dict) -> str:
    """Pick the path whose longest prefix segment is present in the vocabulary.

    For each candidate path, walk up its parent segments (longest-first) and
    return the path whose deepest parent is anchored in *vocab*.  If two paths
    tie, the shorter (less specific) path wins so we stay closer to known
    vocabulary structure.  Falls back to ``paths[0]`` if no prefix is found.
    """

    def _score(path: str) -> tuple[int, int]:
        parts = path.split("/")
        for depth in range(len(parts) - 1, 0, -1):
            prefix = "/".join(parts[:depth])
            if prefix in vocab:
                return depth, -len(parts)  # higher depth wins; fewer parts breaks ties
        return 0, -len(parts)

    return max(paths, key=_score)


@app.get("/api/sources", response_model=SourcesResponse)
async def get_sources() -> SourcesResponse:
    """Return every category source tingbok knows about.

    tingbok is the authority on which sources exist, but clients also need the
    URI prefixes (to tell which source a ``source_uris`` entry came from) and
    the display names (to label a per-source category subtree).  Both used to be
    duplicated client-side, so a new source here did not show up over there
    until the client was released again.  The list is generated from
    :data:`tingbok.sources.SOURCES`; it is not a second hand-kept list.
    """
    return SourcesResponse(
        sources=[
            SourceInfo(
                name=source.name,
                label=source.label,
                uri_prefixes=list(source.uri_prefixes),
                hosts=list(source.hosts),
                homepage=source.homepage,
                is_self=source.is_self,
            )
            for source in SOURCES
        ]
    )


def _parents_of(concept_id: str, vocab: dict[str, Any]) -> list[str]:
    """Return the immediate parents of *concept_id* within *vocab*.

    Declared ``broader``, minus any entry the vocabulary does not have.  Turning
    a path prefix into a parent — what makes ``food/nuts`` a child of ``food``
    — is :func:`_load_vocabulary`'s job and is already recorded in ``broader``
    by the time anything gets here; repeating the rule at this level would be
    dead for a normally loaded vocabulary, and live only for a concept whose
    declared parents all dangle, where it would make this function disagree with
    the ``broader`` that ``GET /api/vocabulary/{id}`` serves for the same
    concept.
    """
    data = vocab.get(concept_id)
    if data is None:
        return []
    broader = data.get("broader") or []
    if isinstance(broader, str):
        broader = [broader]
    # ``vocab.get(b) is not None``, not ``b in vocab``: a bare ``food:`` key in
    # the YAML is a concept id whose value is null, and calling it a parent
    # hands ``None`` to every consumer that then reads the concept's data.
    return [b for b in broader if vocab.get(b) is not None]


def ancestors_of(concept_id: str, vocab: dict[str, Any]) -> list[str]:
    """Every transitive ancestor of *concept_id*, nearest first.

    Breadth-first over :func:`_parents_of`, so a concept with several parents
    reports all of them; already-seen concepts are skipped, which also breaks
    the broader/narrower cycles that turn up in upstream SKOS data.

    The one implementation: ``GET /api/ancestors``,
    :func:`tingbok.embedded.get_ancestors` and :func:`_collect_with_ancestors`
    (behind ``POST /api/vocabulary/resolve``) all call it.  Two hand-written
    copies of a tree walk that disagree subtly is the problem this endpoint
    exists to solve, and having one inside this repository would be worse than
    having one in a client.
    """
    ancestors: list[str] = []
    seen: set[str] = {concept_id}
    queue: list[str] = _parents_of(concept_id, vocab)
    while queue:
        current = queue.pop(0)
        if current in seen:
            continue
        seen.add(current)
        ancestors.append(current)
        queue.extend(_parents_of(current, vocab))
    return ancestors


@app.get("/api/ancestors/{concept_id:path}", response_model=AncestorsResponse)
async def get_concept_ancestors(concept_id: str) -> AncestorsResponse:
    """Return every transitive ancestor of a concept, nearest first.

    ``GET /api/vocabulary`` serves a flat list that each client then has to
    re-structure, so "is soybeans food?" was answered by a hand-written tree
    walk in every client, each subtly different.  This answers it once, here.

    Its own path namespace, rather than ``/api/vocabulary/{id}/ancestors``:
    concept ids are themselves paths, so that shape collides with a concept
    genuinely called ``x/ancestors`` — and whichever way such a collision is
    resolved, one of the two is then unreachable.
    """
    from fastapi import HTTPException

    # A concept id never ends in a slash, so this can only be a typo.
    concept_id = concept_id.rstrip("/")
    if concept_id not in vocabulary:
        raise HTTPException(status_code=404, detail=f"Concept '{concept_id}' not found")
    return AncestorsResponse(id=concept_id, ancestors=ancestors_of(concept_id, vocabulary))


@app.get("/api/vocabulary/{concept_id:path}")
async def get_vocabulary_concept(concept_id: str) -> VocabularyConcept:
    """Return a single concept from the vocabulary.

    If labels have not yet been fetched for this concept by the background task,
    they are fetched on-demand before the response is built.
    """
    from fastapi import HTTPException

    data = vocabulary.get(concept_id)
    if data is None:
        raise HTTPException(status_code=404, detail=f"Concept '{concept_id}' not found")
    if concept_id not in _concepts_fetched:
        await _fetch_concept_labels(concept_id, data)
    return _vocabulary_concept_from_data(concept_id, data)


def _write_vocabulary_concept_update(
    concept_id: str,
    body: VocabularyConceptUpdateRequest,
    vocab_path: Path,
) -> None:
    """Apply *body* to *concept_id* in *vocab_path* using ruamel.yaml.

    Creates the concept (and any missing ancestor concepts in the path) if
    they do not yet exist.  Preserves all existing comments and formatting.
    """
    try:
        from ruamel.yaml import YAML  # noqa: PLC0415
    except ImportError as exc:
        raise RuntimeError("ruamel.yaml is required for vocabulary writes") from exc

    yaml_rw = YAML()
    yaml_rw.preserve_quotes = True

    if vocab_path.exists():
        with open(vocab_path) as f:
            doc = yaml_rw.load(f)
    else:
        doc = {"concepts": {}}

    concepts: dict = doc.setdefault("concepts", {})

    # This path reads with ruamel and never goes through _load_vocabulary, so
    # it needs the same normalisation: a deployment's own copy under
    # TINGBOK_DATA_DIR keeps any concept it has edited itself, so the bad shape can
    # still be on disk even though the packaged file is fixed.
    coerce_scalar_source_uris(concepts)

    parts = concept_id.split("/")

    # Ensure all ancestor concepts exist.
    for depth in range(1, len(parts)):
        ancestor_id = "/".join(parts[:depth])
        if ancestor_id not in concepts or concepts[ancestor_id] is None:
            label = parts[depth - 1].replace("_", " ").replace("-", " ").title()
            concepts[ancestor_id] = {"prefLabel": label}

    # Ensure the concept itself exists.
    if concept_id not in concepts or concepts[concept_id] is None:
        label = parts[-1].replace("_", " ").replace("-", " ").title()
        concepts[concept_id] = {"prefLabel": label}

    entry = concepts[concept_id]

    if body.prefLabel is not None:
        entry["prefLabel"] = body.prefLabel
    if body.labels:
        if "labels" not in entry or entry["labels"] is None:
            entry["labels"] = {}
        entry["labels"].update(body.labels)
    if body.altLabel:
        if "altLabel" not in entry or entry["altLabel"] is None:
            entry["altLabel"] = {}
        for lang, alts in body.altLabel.items():
            if lang not in entry["altLabel"]:
                entry["altLabel"][lang] = []
            for alt in alts:
                if alt not in entry["altLabel"][lang]:
                    entry["altLabel"][lang].append(alt)
    if body.add_source_uris:
        if "source_uris" not in entry or entry["source_uris"] is None:
            entry["source_uris"] = []
        for uri in body.add_source_uris:
            if uri not in entry["source_uris"]:
                entry["source_uris"].append(uri)
    if body.remove_source_uris:
        entry["source_uris"] = [u for u in (entry.get("source_uris") or []) if u not in body.remove_source_uris]
    if body.add_excluded_sources:
        if "excluded_sources" not in entry or entry["excluded_sources"] is None:
            entry["excluded_sources"] = []
        for src in body.add_excluded_sources:
            if src not in entry["excluded_sources"]:
                entry["excluded_sources"].append(src)
    if body.remove_excluded_sources:
        entry["excluded_sources"] = [
            s for s in (entry.get("excluded_sources") or []) if s not in body.remove_excluded_sources
        ]

    dump_yaml_atomically(yaml_rw, doc, vocab_path)


@app.put("/api/vocabulary/{concept_id:path}", response_model=VocabularyConcept)
async def put_vocabulary_concept(
    concept_id: str, body: VocabularyConceptUpdateRequest, request: Request
) -> VocabularyConcept:
    """Create or update a vocabulary concept.

    Creates the concept entry (and any missing ancestors in the path hierarchy)
    if it does not yet exist.  All body fields are optional; omitted fields
    leave existing data unchanged.

    Changes are persisted to ``vocabulary.yaml`` and immediately reflected in
    the in-memory vocabulary so subsequent GET requests see the updated data.
    """
    global vocabulary, _category_index, _vocab_uri_index  # noqa: PLW0603

    await asyncio.to_thread(_write_vocabulary_concept_update, concept_id, body, VOCABULARY_PATH)
    _schedule_git_commit(ip=request.client.host if request.client else None)

    # Reload so path-inference and narrower computation are consistent.
    vocabulary = _load_vocabulary()
    _vocab_uri_index = _build_vocab_uri_index(vocabulary)
    _category_index = None

    data = vocabulary.get(concept_id)
    if data is None:
        from fastapi import HTTPException  # noqa: PLC0415

        raise HTTPException(status_code=500, detail="Concept write succeeded but could not be read back")

    return _vocabulary_concept_from_data(concept_id, data)


def _lookup_in_vocabulary(label: str, lang: str) -> VocabularyConcept | None:
    """Look up a label in the loaded vocabulary (no SKOS network calls).

    Checks concept IDs, prefLabels, altLabels, path aliases, and separator
    variants.  Returns a VocabularyConcept on hit, None on miss.
    """
    label_lower = label.lower()
    _nb_langs = {"nb", "no", "nn"}

    def _alias_lang_matches(alias_lang: str, req_lang: str) -> bool:
        return alias_lang == req_lang or (alias_lang in _nb_langs and req_lang in _nb_langs)

    # 1. Direct concept ID or separator variants
    data = vocabulary.get(label)
    if data is not None:
        return _vocabulary_concept_from_data(label, data)
    for variant in _separator_variants(label):
        data = vocabulary.get(variant)
        if data is not None:
            return _vocabulary_concept_from_data(variant, data)

    # 2. Language path alias (e.g. "klær/vinter" → clothing/thermal when lang=nb)
    if "/" in label:
        for concept_id, vdata in vocabulary.items():
            for alias_lang, aliases in (vdata.get("path_aliases") or {}).items():
                if _alias_lang_matches(alias_lang, lang):
                    if label_lower in [a.lower() for a in aliases]:
                        return _vocabulary_concept_from_data(concept_id, vdata)

    # 2b. Translated root segment (e.g. "mat/baking" → food/baking because "mat" is
    #     the nb altLabel of "food").  Tries to find a root concept whose altLabel
    #     matches the first path segment, then looks up the reconstructed canonical path.
    if "/" in label:
        root, rest = label.split("/", 1)
        root_lower = root.lower()
        for root_id, root_vdata in vocabulary.items():
            if "/" in root_id or root_vdata is None:
                continue
            for alts in (root_vdata.get("altLabel") or {}).values():
                if root_lower in [a.lower() for a in alts]:
                    candidate = root_id + "/" + rest
                    cand_data = vocabulary.get(candidate)
                    if cand_data is not None:
                        return _vocabulary_concept_from_data(candidate, cand_data)
                    break  # root matched but candidate path not in vocabulary

    # 3. prefLabel / altLabel / runtime-fetched labels (check all separator variants)
    label_variants = {label_lower} | {v.lower() for v in _separator_variants(label)}
    for concept_id, vdata in vocabulary.items():
        if vdata.get("prefLabel", "").lower() in label_variants:
            return _vocabulary_concept_from_data(concept_id, vdata)
        for alts in (vdata.get("altLabel") or {}).values():
            if any(a.lower() in label_variants for a in alts):
                return _vocabulary_concept_from_data(concept_id, vdata)
        for alts in (_fetched_alt_labels.get(concept_id) or {}).values():
            if any(a.lower() in label_variants for a in alts):
                return _vocabulary_concept_from_data(concept_id, vdata)
        for lbl in (_fetched_labels.get(concept_id) or {}).values():
            if lbl.lower() in label_variants:
                return _vocabulary_concept_from_data(concept_id, vdata)

    # 4. Singular/plural variants.  Builds number variations of every separator
    #    form from step 3 (so "fruit-juices" is tried as "fruit juice" just as the
    #    singular "fruit-juice" is), and — like step 3 — matches them against
    #    prefLabels, altLabels, and the runtime-enriched label caches, where
    #    altLabels such as "fruit juice" typically live.  Reuses ``label_variants``
    #    (separators) and ``text.number_variations`` (number) so the inflection
    #    rules live in one place.
    number_variants = {v for base in label_variants for v in number_variations(base)} - label_variants
    if number_variants:
        for concept_id, vdata in vocabulary.items():
            if vdata.get("prefLabel", "").lower() in number_variants:
                return _vocabulary_concept_from_data(concept_id, vdata)
            for alts in (vdata.get("altLabel") or {}).values():
                if any(a.lower() in number_variants for a in alts):
                    return _vocabulary_concept_from_data(concept_id, vdata)
            for alts in (_fetched_alt_labels.get(concept_id) or {}).values():
                if any(a.lower() in number_variants for a in alts):
                    return _vocabulary_concept_from_data(concept_id, vdata)
            for lbl in (_fetched_labels.get(concept_id) or {}).values():
                if lbl.lower() in number_variants:
                    return _vocabulary_concept_from_data(concept_id, vdata)

    # 5. Reverse label cache from previous SKOS lookups
    cached = _skos_label_cache.get((label_lower, lang))
    if cached is not None:
        c_id, c_labels, c_alts, c_uris, c_broader, c_desc, c_wiki = cached
        return VocabularyConcept(
            id=c_id,
            prefLabel=c_labels.get(lang, label),
            source_uris=c_uris,
            broader=c_broader,
            labels=c_labels,
            altLabel=c_alts,
            description=c_desc,
            wikipediaUrl=c_wiki,
        )

    return None


def _add_input_label_as_altlabel(concept: VocabularyConcept, label: str, lang: str) -> None:
    """Record a raw input label as an altLabel on its canonical concept.

    Used when a resolve input matched a concept via altLabel / prefLabel / number
    variant: the original spelling is folded into the canonical concept's
    altLabels (under ``lang``) so clients can resolve the raw label back to this
    one ID.  No-op if the label already appears among any of the concept's labels
    (case-insensitive), so e.g. a plural that equals the prefLabel is not added.
    """
    label_lower = label.lower()
    if concept.prefLabel.lower() == label_lower:
        return
    for alts in concept.altLabel.values():
        if any(a.lower() == label_lower for a in alts):
            return
    concept.altLabel.setdefault(lang, []).append(label)


def _collect_with_ancestors(
    concept_id: str,
    result: dict[str, VocabularyConcept],
) -> None:
    """Add concept_id and all its vocabulary ancestors to result.

    The walk itself is :func:`ancestors_of`, which is also what ``GET
    /api/ancestors`` answers with — this only turns the ids it returns into
    concepts.  Cycle-breaking comes with it.
    """
    data = vocabulary.get(concept_id)
    if data is None:
        return
    result.setdefault(concept_id, _vocabulary_concept_from_data(concept_id, data))
    for ancestor_id in ancestors_of(concept_id, vocabulary):
        if ancestor_id not in result:
            result[ancestor_id] = _vocabulary_concept_from_data(ancestor_id, vocabulary[ancestor_id])


async def _note_source_conflicts(
    lang: str, skos_sources: Sequence[str], results_by_label: dict[str, Sequence[tuple]]
) -> None:
    """Record a warning for each label the sources place under different top-level roots.

    It tells the operator where the vocabulary may need ``excluded_sources``.
    The results are those of :func:`_fetch_one_skos_source`, one per source.
    Labels that are category paths are left out: the sources only have fuzzy
    hits for those.
    """
    conflicts = {}
    for label, results in results_by_label.items():
        paths = {src: src_paths for src, (_, src_paths, _, _) in zip(skos_sources, results, strict=False) if src_paths}
        roots = {src: src_paths[0].split("/")[0] for src, src_paths in paths.items()}
        if "/" not in label and len(set(roots.values())) > 1:
            conflicts[label] = (roots, paths)
    if conflicts:
        await asyncio.to_thread(record_lookup_warnings, WARNINGS_PATH, lang, conflicts)


@app.post("/api/vocabulary/resolve", response_model=VocabularyResolveResponse)
async def resolve_vocabulary(request: VocabularyResolveRequest) -> VocabularyResolveResponse:
    """Resolve a list of category labels to a tailored vocabulary.

    For each label the inventory uses, returns the matching concept plus all
    ancestor concepts needed to render a complete category tree.  Concepts not
    found in the vocabulary are returned as minimal stubs with
    ``source="inventory"`` so the client can still represent them in the tree.

    This is the preferred alternative to ``GET /api/vocabulary`` for clients
    that only need a subset of the vocabulary: one round-trip, no local
    hierarchy-building needed, and every concept carries its canonical URI.
    """
    lang = request.lang
    skos_sources: tuple[str, ...] = () if request.offline else skos_lookup_sources()

    # Phase 1: resolve all labels.  Vocabulary hits are resolved directly; unknown
    # labels are looked up in all SKOS sources in parallel so hierarchy paths and
    # source URIs are available for the bridging step below.
    vocab_hits: dict[str, VocabularyConcept] = {}
    skos_labels: list[str] = []

    for label in request.labels:
        hit = _lookup_in_vocabulary(label, lang)
        if hit is not None:
            vocab_hits[label] = hit
        else:
            skos_labels.append(label)

    # Fetch SKOS and OFF data for all unresolved labels in parallel.  OFF is a
    # local taxonomy, so it is consulted offline too — but offline it may only
    # use a taxonomy file already on disk, never download one.
    async def _fetch_all_sources(label: str) -> tuple[str, list[tuple], dict[str, str], tuple]:
        """Return (label, per_source_results, combined_uri_map, (off_concept, off_graph)) for one label."""
        lookup_label = label.replace("_", " ").replace("-", " ")
        off_task = asyncio.to_thread(_lookup_off, lookup_label, lang, not request.offline)
        *per_source, off_result = await asyncio.gather(
            *(_fetch_one_skos_source(lookup_label, s, lang) for s in skos_sources), off_task
        )
        uri_map: dict[str, str] = {}
        for _, _, _, m in per_source:
            uri_map.update(m)
        return label, per_source, uri_map, off_result

    skos_fetches = await asyncio.gather(*(_fetch_all_sources(lbl) for lbl in skos_labels))
    await _note_source_conflicts(lang, skos_sources, {label: per_source for label, per_source, _, _ in skos_fetches})
    # GPT is a local taxonomy file too, so it is consulted offline as well.
    gpt_hits = await asyncio.gather(
        *(asyncio.to_thread(_lookup_gpt_path, lbl.replace("_", " ").replace("-", " "), lang) for lbl in skos_labels)
    )
    gpt_by_label = dict(zip(skos_labels, gpt_hits, strict=True))

    # Phase 2: build per-label URI → input_label index so descendants can reference
    # sibling labels resolved in the same batch by their input label (not SKOS concept_id).
    # Start from the static vocabulary index and overlay batch-level entries.
    local_uri_to_label: dict[str, str] = dict(_vocab_uri_index)

    for label, per_source, _, (off_concept, _) in skos_fetches:
        off_uris = [off_concept["uri"]] if off_concept else []
        for uri in [u for _, _, uris, _ in per_source for u in uris] + off_uris:
            n = _normalise_uri(uri)
            if n and n not in local_uri_to_label:
                local_uri_to_label[n] = label  # input label as concept ID

    # The SKOS paths are built from labels in the lookup language.  For another
    # language than English, the English label of every segment URI in the
    # batch is fetched up front, once each, to name the segments after.
    english_by_uri: dict[str, str] = {}
    if lang != "en":
        segment_uris = [
            uri
            for _, per_source, _, _ in skos_fetches
            for _, paths, _, seg_map in per_source
            if paths
            for uri in seg_map.values()
        ]
        english_by_uri = await _english_labels_by_uri(segment_uris, SKOS_CACHE_DIR)

    # Phase 3: build VocabularyConcept for each SKOS-resolved label and assemble response
    concepts: dict[str, VocabularyConcept] = {}
    unresolved: list[str] = []

    # Add vocabulary hits (with full ancestor chain).
    # When the input label differs from the canonical concept ID (e.g. altLabel
    # "fresh-milk" → concept "whole-milk", or singular "vegetable" → "vegetables"),
    # record the raw input as an altLabel on the canonical concept rather than
    # emitting a separate bridge node.  A bridge node keyed by the input label
    # would split synonym/number variants into disjoint sibling concepts on the
    # client (so e.g. "vegetable" and "vegetables" never match each other); an
    # altLabel keeps everything anchored to one canonical ID.
    for _label, hit in vocab_hits.items():
        _collect_with_ancestors(hit.id, concepts)
        if _label != hit.id:
            canonical = concepts.get(hit.id)
            if canonical is not None:
                _add_input_label_as_altlabel(canonical, _label, lang)

    for label, per_source, uri_map, (off_concept, off_graph) in skos_fetches:
        lookup_label = label.replace("_", " ").replace("-", " ")
        off_uri: str | None = off_concept["uri"] if off_concept else None

        # OFF matched a node the vocabulary already has (e.g. a French label for
        # en:strained-tomatoes → passata): fold into that concept like a vocabulary hit.
        canonical_id = _vocab_uri_index.get(off_uri) if off_uri else None
        if canonical_id:
            _collect_with_ancestors(canonical_id, concepts)
            _add_input_label_as_altlabel(concepts[canonical_id], label, lang)
            continue

        merged_labels: dict[str, str] = {}
        source_uris: list[str] = []
        all_paths: list[str] = []

        for _, (concept, paths, uris, _) in zip(skos_sources, per_source, strict=False):
            if concept is None:
                continue
            for uri in uris:
                uri = _normalise_uri(uri)
                if uri and uri not in source_uris:
                    source_uris.append(uri)
            for p in paths:
                if p not in all_paths:
                    all_paths.append(p)
            if lang not in merged_labels:
                pref_label_val = concept.get("prefLabel", label)
                merged_labels[lang] = pref_label_val
        gpt_uri, gpt_path = gpt_by_label.get(label) or (None, None)
        if gpt_uri and gpt_uri not in source_uris:
            source_uris.append(gpt_uri)
        # An OFF match that does not lead into the vocabulary places nothing:
        # without SKOS results the label stays unresolved (with its OFF URI),
        # so a client still knows to look again later.
        if not source_uris and not all_paths and not off_graph:
            unresolved.append(label)
            concepts[label] = VocabularyConcept(
                id=label,
                prefLabel=label,
                broader=[],
                narrower=[],
                uri=f"{TINGBOK_BASE_URL}/api/vocabulary/{label}",
                source_uris=[off_uri] if off_uri else [],
                labels={lang: label},
            )
            continue
        if off_concept:
            source_uris.append(off_uri)
            merged_labels.setdefault(lang, off_concept.get("prefLabel", lookup_label))

        # The SKOS paths are built from labels in the lookup language; the stubs
        # made from their prefixes get English ids, like lookup's.  The concept
        # itself keeps the input label as its id (the client's own string, see
        # below), and its English spelling at the end of each path is self too.
        self_ids = {label}
        if lang != "en" and all_paths:
            all_paths, uri_map = _english_segment_paths(all_paths, uri_map, english_by_uri, local_uri_to_label)
            self_ids.update(p.rsplit("/", 1)[-1] for p in all_paths)

        # broader is the union of every source's parents: the OFF chain where it
        # leads into the vocabulary, and the SKOS paths that hang from an inventory
        # root.  Only when nothing survives that filter are the unfiltered SKOS
        # paths used, so a concept is never left without a parent it used to have.
        rel_paths, rel_uri_map = _relevant_skos(all_paths, uri_map, local_uri_to_label)
        if gpt_path and gpt_path not in rel_paths:
            rel_paths.append(gpt_path)
        broader = _union_broader(
            _off_broader(off_uri, off_graph, local_uri_to_label, label) if off_graph else [],
            _build_broader_from_paths(rel_paths, rel_uri_map, local_uri_to_label, self_ids),
        )
        if not broader:
            rel_paths, rel_uri_map = all_paths, uri_map
            broader = _build_broader_from_paths(all_paths, uri_map, local_uri_to_label, self_ids)

        # Use INPUT LABEL as concept ID (not the SKOS-derived vocabulary-anchored path)
        # so that resolve_category() on the client side finds concepts by their raw label.
        pref_label_str = merged_labels.get(lang, lookup_label)
        resolved_concept = VocabularyConcept(
            id=label,
            prefLabel=pref_label_str,
            broader=broader,
            narrower=[],
            uri=f"{TINGBOK_BASE_URL}/api/vocabulary/{label}",
            source_uris=source_uris,
            labels=merged_labels,
        )
        concepts[label] = resolved_concept

        # Pull in vocabulary ancestors for any vocabulary concept IDs in broader.
        # Also create minimal stubs for derived (path-segment-normalised) concept IDs
        # so that JS clients can resolve them in the offline category browser.
        for parent_id in broader:
            if parent_id in vocabulary:
                _collect_with_ancestors(parent_id, concepts)
        if off_graph:
            _add_off_graph_concepts(off_uri, off_graph, local_uri_to_label, concepts, lang)
        # Every path prefix above the concept is a concept too: the vocabulary's
        # own (with its ancestors), or a stub, so no parent named here dangles.
        for path in rel_paths:
            parts = path.split("/")
            parent_id: str | None = None
            for i in range(1, len(parts)):
                prefix = "/".join(parts[:i])
                derived_id = _segment_id(prefix, rel_uri_map, local_uri_to_label)
                if derived_id in vocabulary:
                    _collect_with_ancestors(derived_id, concepts)
                elif derived_id != label and derived_id not in concepts:
                    seg_uri = rel_uri_map.get(prefix)
                    concepts[derived_id] = VocabularyConcept(
                        id=derived_id,
                        prefLabel=parts[i - 1].replace("_", " ").replace("-", " ").title(),
                        broader=[parent_id] if parent_id and parent_id != derived_id else [],
                        narrower=[],
                        uri=f"{TINGBOK_BASE_URL}/api/vocabulary/{derived_id}",
                        source_uris=[seg_uri] if seg_uri else [],
                        labels={},
                    )
                parent_id = derived_id

    return VocabularyResolveResponse(concepts=concepts, unresolved=unresolved)


async def _fetch_one_skos_source(
    lookup_label: str,
    source: str,
    lang: str,
) -> tuple[dict | None, list[str], list[str], dict[str, str]]:
    """Fetch concept from one SKOS source.  Returns (concept, paths, source_uris, uri_map).  Never raises."""
    try:
        found_lang = lang
        concept = await asyncio.to_thread(skos_service.lookup_concept, lookup_label, lang, source, SKOS_CACHE_DIR)
        if not concept:
            for fallback_lang in _fallback_langs(lang):
                concept = await asyncio.to_thread(
                    skos_service.lookup_concept, lookup_label, fallback_lang, source, SKOS_CACHE_DIR
                )
                if concept:
                    found_lang = fallback_lang
                    break
        if not concept:
            return None, [], [], {}
        uri = concept.get("uri") or ""
        paths, found, uri_map = await asyncio.to_thread(
            skos_service.build_hierarchy_paths, lookup_label, found_lang, source, SKOS_CACHE_DIR
        )
        return concept, (paths if found else []), ([uri] if uri else []), (uri_map if found else {})
    except Exception as exc:
        logger.debug("Lookup failed for '%s' via %s: %s", lookup_label, source, exc)
        return None, [], [], {}


def _all_remote_sources_failed(lookup_label: str, lang: str, sources: Iterable[str]) -> bool:
    """Did every source asked over the network fail, in *lang* or a fallback language?"""
    local = {"agrovoc"} if skos_service.get_agrovoc_store(SKOS_CACHE_DIR) is not None else set()
    return all(
        any(
            skos_service.lookup_failed_recently(lookup_label, lg, source, SKOS_CACHE_DIR)
            for lg in [lang, *_fallback_langs(lang)]
        )
        for source in sources
        if source not in local
    )


@app.get("/api/lookup/{label:path}")
async def lookup_concept(
    label: str,
    lang: str = "en",
) -> VocabularyConcept:
    """Look up a concept by label or ID, merging data from all available sources.

    1. If ``label`` matches a vocabulary concept ID or prefLabel/altLabel → return
       that concept (already enriched with external-source data in the background).
    2. Otherwise query AGROVOC, DBpedia and Wikidata **in parallel**, merge labels,
       altLabels, descriptions and source URIs from all sources (plus GPT and Open
       Food Facts), and derive the canonical concept ID from the hierarchy path.
       ``broader`` comes from the Open Food Facts taxonomy when its parents lead
       into the vocabulary, otherwise from the SKOS paths.  Returns 404 when no
       source finds the label, and 503 when all the sources asked over the
       network failed and the local ones do not know it either: a client may
       cache a 404 as "no such concept".

    A label with a slash in it is taken for a category path, which no external
    source has: it is answered from the vocabulary only, and is otherwise a 404
    (as "AC/DC" is, too).
    """
    from fastapi import HTTPException

    # Steps 1–2.5: vocabulary-only lookup (no SKOS network calls)
    vocab_hit = _lookup_in_vocabulary(label, lang)
    if vocab_hit is not None:
        return vocab_hit
    if "/" in label:
        raise HTTPException(status_code=404, detail=f"Category path '{label}' not found in the vocabulary")

    # 3. Query all SKOS sources in parallel, merge results
    skos_sources = skos_lookup_sources()
    fetch_languages = _DEFAULT_FETCH_LANGUAGES

    # External sources index natural-language labels with spaces, not underscores or dashes.
    # Normalise the lookup label so "olive_oil" queries as "olive oil".
    lookup_label = label.replace("_", " ").replace("-", " ")

    results = await asyncio.gather(*(_fetch_one_skos_source(lookup_label, s, lang) for s in skos_sources))

    # Merge across sources
    merged_labels: dict[str, str] = {}
    merged_alts: dict[str, list[str]] = {}
    source_uris: list[str] = []
    descriptions: list[str] = []
    wikipedia_url: str | None = None
    concept_id: str | None = None
    pref_label: str = label
    all_paths: list[str] = []  # every path from every source, for multi-path broader
    combined_uri_map: dict[str, str] = {}  # path_segment → URI across all sources

    for source, (concept, paths, uris, uri_map) in zip(skos_sources, results, strict=False):
        if concept is None:
            continue

        # Collect source URIs (normalise http → https)
        for uri in uris:
            uri = _normalise_uri(uri)
            if uri and uri not in source_uris:
                source_uris.append(uri)

        # Accumulate all paths; canonical ID chosen below once all sources are merged
        for p in paths:
            if p not in all_paths:
                all_paths.append(p)

        combined_uri_map.update(uri_map)

        # Collect prefLabel (en wins if available)
        if lang not in merged_labels:
            pref_label = concept.get("prefLabel", label)
            merged_labels[lang] = pref_label

        # Fetch labels + altLabels for all languages
        uri = concept.get("uri")
        if uri:
            fetched = await asyncio.to_thread(skos_service.get_labels, uri, fetch_languages, source, SKOS_CACHE_DIR)
            for lg, lbl in fetched.items():
                merged_labels.setdefault(lg, lbl)

            fetched_alts = await asyncio.to_thread(
                skos_service.get_alt_labels, uri, fetch_languages, source, SKOS_CACHE_DIR
            )
            for lg, alts in fetched_alts.items():
                existing = merged_alts.setdefault(lg, [])
                for alt in alts:
                    if alt not in existing:
                        existing.append(alt)

            desc = await asyncio.to_thread(skos_service.get_description, uri, source, lang, SKOS_CACHE_DIR)
            if desc:
                descriptions.append(desc)

        if not wikipedia_url:
            wikipedia_url = concept.get("wikipediaUrl")

    # Also query GPT (local taxonomy, no network) — provides product hierarchy paths
    gpt_concept = await asyncio.to_thread(gpt_service.lookup_concept, lookup_label, lang, _CACHE_BASE)
    gpt_path_for_broader: str | None = None
    if gpt_concept:
        gpt_uri = gpt_concept.get("uri", "")
        if gpt_uri and gpt_uri not in source_uris:
            source_uris.append(gpt_uri)
        gpt_path_for_broader = _gpt_path_from_parts(gpt_concept.get("path_parts", []))
        gpt_labels = await asyncio.to_thread(gpt_service.get_labels, gpt_uri, fetch_languages, _CACHE_BASE)
        for lg, lbl in gpt_labels.items():
            merged_labels.setdefault(lg, lbl)

    # Also query OFF (local food taxonomy) — URI, multilingual labels, and the
    # hierarchy when its parents lead into the vocabulary.
    off_concept, off_graph = await asyncio.to_thread(_lookup_off, lookup_label, lang)
    if off_concept:
        off_uri = off_concept.get("uri", "")
        if off_uri and off_uri not in source_uris:
            source_uris.append(off_uri)
        off_labels = await asyncio.to_thread(off_service.get_labels, off_uri, fetch_languages)
        for lg, lbl in off_labels.items():
            merged_labels.setdefault(lg, lbl)
        off_alts = await asyncio.to_thread(off_service.get_alt_labels, off_uri, fetch_languages)
        for lg, alts in off_alts.items():
            existing = merged_alts.setdefault(lg, [])
            for alt in alts:
                if alt not in existing:
                    existing.append(alt)

    if not source_uris and not all_paths:
        if _all_remote_sources_failed(lookup_label, lang, skos_sources):
            raise HTTPException(status_code=503, detail=f"No source could be asked about '{label}'; try again later")
        raise HTTPException(status_code=404, detail=f"Concept '{label}' not found in vocabulary or SKOS sources")

    await _note_source_conflicts(lang, skos_sources, {label: results})

    # Paths under an inventory root (or cut at a vocabulary bridge), plus GPT's
    rel_paths, rel_uri_map = _relevant_skos(all_paths, combined_uri_map)
    if gpt_path_for_broader and gpt_path_for_broader not in rel_paths:
        rel_paths.append(gpt_path_for_broader)

    # Concept ID: the slug of the best path, preferring the relevant ones; else the label's slug.
    # Ids are English, like the vocabulary's: a non-English lookup takes its leaf
    # from the English label when a source has one, not from the looked-up label
    # or from a path a source built out of labels in the lookup language.
    en_label = _english_label(merged_labels) if lang != "en" else ""
    localised_leaf: str | None = None
    if rel_paths or all_paths:
        id_paths, id_uri_map = (rel_paths, rel_uri_map) if rel_paths else (all_paths, combined_uri_map)
        best_path = _best_vocabulary_anchored_path(id_paths, vocabulary)
        # The path's own leaf, in the lookup language: when the id is
        # taken from the English label, a parent that repeats this spelling
        # (Wikidata's …/seil/seil) is still the concept itself.
        localised_leaf = best_path.split("/")[-1]
        id_path = _with_leaf(best_path, en_label) if en_label else best_path
        concept_id = _slug_id(id_path, id_uri_map.get(best_path))
    if concept_id is None:
        concept_id = (en_label or lookup_label).lower().replace(" ", "-")

    # The sources say this is a concept the vocabulary has (the label was a
    # spelling the vocabulary lookup missed): answer with the vocabulary's own
    # concept, the label added as an altLabel, as resolve does.
    if concept_id in vocabulary and not concept_id.startswith("_"):
        known = _vocabulary_concept_from_data(concept_id, vocabulary[concept_id])
        _add_input_label_as_altlabel(known, label, lang)
        return known

    # Build broader from ALL paths and URI bridging.
    # self_ids excludes both the full concept_id path and its normalised last segment
    # (e.g. "food/spices/cumin" and "cumin") so neither appears as its own ancestor.
    _concept_seg = concept_id.split("/")[-1].replace("_", "-").replace(" ", "-").lower() if concept_id else None
    _self_ids: set[str] = {concept_id} if concept_id else set()
    if _concept_seg:
        _self_ids.add(_concept_seg)
    # The id may be English while the paths are in the lookup language: the
    # lookup-language spellings of the concept are self too.
    if en_label:
        _self_ids.add(lookup_label)
        if localised_leaf:
            _self_ids.add(localised_leaf)
    # Union of OFF's chain and the SKOS paths under an inventory root (same
    # rule as resolve_vocabulary); unfiltered SKOS only when nothing else is left.
    rel_fallback = concept_id if concept_id and concept_id.split("/", 1)[0] in _inventory_roots() else None
    broader = _union_broader(
        _off_vocabulary_broader(off_concept["uri"], off_graph, _concept_seg or label) if off_graph else [],
        _build_broader_from_paths(
            rel_paths, rel_uri_map, _vocab_uri_index, _self_ids, fallback_concept_id=rel_fallback
        ),
    )
    if broader and not any(b in vocabulary for b in broader):
        # Lookup emits no stubs: name the nearest vocabulary anchor too, so one
        # call still places the concept in the vocabulary.
        broader = _union_broader(broader, _nearest_vocabulary_ancestors(rel_paths, rel_uri_map, _self_ids))
    if not broader:
        broader = _build_broader_from_paths(
            all_paths, combined_uri_map, _vocab_uri_index, _self_ids, fallback_concept_id=concept_id
        )
    best_description = max(descriptions, key=len) if descriptions else None

    # Populate reverse label cache so future non-English lookups can find this concept
    # without re-querying all SKOS sources.
    cache_entry = (concept_id, merged_labels, merged_alts, source_uris, broader, best_description, wikipedia_url)
    for lg, lbl in merged_labels.items():
        _skos_label_cache[(lbl.lower(), lg)] = cache_entry

    return VocabularyConcept(
        id=concept_id,
        prefLabel=merged_labels.get(lang, pref_label),
        source_uris=source_uris,
        broader=broader,
        labels=merged_labels,
        altLabel=merged_alts,
        description=best_description,
        wikipediaUrl=wikipedia_url,
    )


# The MCP server snapshots the app's routes when it is constructed, so this has
# to come after every endpoint in this module and not merely after the routers
# are included — built at the top, it saw the two routers and none of the
# vocabulary, sources or ancestors endpoints, which is not what an exclusion
# list is asking for.
#
# Exclusions are matched on method and path rather than on FastAPI's generated
# operation ids: an id is a name FastAPI derives and may change, and an
# exclusion naming an id that does not exist fails open — the endpoint stays
# exposed and nothing complains.  A path pattern says what is meant.
_mcp = FastMCP.from_fastapi(
    app,
    name="tingbok",
    instructions="Product and category lookup service for domestic inventory systems",
    route_maps=[
        RouteMap(pattern=r"^/health$", mcp_type=MCPType.EXCLUDE),
        RouteMap(pattern=r"^/api/skos/cache$", mcp_type=MCPType.EXCLUDE),
        # Read-only over MCP: this one rewrites vocabulary.yaml and commits it.
        RouteMap(methods=["PUT"], pattern=r"^/api/vocabulary/", mcp_type=MCPType.EXCLUDE),
    ],
)

# ``http_app()`` is a Starlette app with a lifespan of its own (it owns the
# session manager); mounting it without running that lifespan yields a /mcp
# that 500s on the first request.  ``lifespan`` above enters it around its own
# yield, which is why this is a module global rather than a local.
_mcp_app = _mcp.http_app(path="/")


class _BareMcpPath:
    """Serve the MCP endpoint at ``/mcp`` as well as at ``/mcp/``.

    ``http_app()`` insists on a route path starting with ``/``, so the endpoint
    can only sit at ``/mcp/`` once mounted.  Starlette's ``Mount`` does not
    match the prefix on its own, so bare ``/mcp`` falls through to the router's
    slash redirect: a 307 preserves method and body, and a client that follows
    redirects is fine, but the previous MCP mount answered ``/mcp`` directly and
    an already-configured client should not have to care.

    Rewriting the scope is deliberate — a ``BaseHTTPMiddleware`` would wrap the
    response, and this endpoint streams server-sent events.
    """

    def __init__(self, app: object) -> None:
        self._app = app

    async def __call__(self, scope: dict, receive: object, send: object) -> None:
        if scope["type"] == "http" and scope.get("path") == "/mcp":
            scope = {**scope, "path": "/mcp/", "raw_path": b"/mcp/"}
        await self._app(scope, receive, send)


app.mount("/mcp", _mcp_app)
app.add_middleware(_BareMcpPath)
