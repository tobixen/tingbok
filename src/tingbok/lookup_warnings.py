"""The file of labels whose sources disagree about what they mean.

"Bedding" is litter for animals to AGROVOC and bedclothes to DBpedia.  When the
sources place a looked-up label under different top-level roots, it is noted
here, for the operator to add ``excluded_sources`` to the vocabulary.
"""

import json
import logging
import threading
import time
from pathlib import Path

from tingbok.fileutil import write_atomically

logger = logging.getLogger(__name__)

#: How many labels the file holds; the ones not seen for longest are dropped.
MAX_WARNINGS = 1000

#: How many hierarchy paths are kept per source; Wikidata can have hundreds.
MAX_PATHS_PER_SOURCE = 10

#: Held from reading the file to replacing it, so no warning is lost.
_lock = threading.Lock()


def _load(path: Path) -> dict[str, dict]:
    """Return the warnings in *path*, empty when it is missing or not valid.

    An I/O error is raised: it says nothing about the content, which the
    caller would otherwise replace.
    """
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except ValueError as exc:
        logger.warning("Starting %s afresh, it is not valid JSON: %s", path, exc)
        return {}
    if not isinstance(data, dict):
        return {}
    return {label: entry for label, entry in data.items() if isinstance(entry, dict)}


def record_lookup_warning(
    path: Path, label: str, lang: str, source_roots: dict[str, str], source_paths: dict[str, list[str]]
) -> None:
    """Note in the JSON file *path* that the sources disagree about *label*.

    There is one entry per label, the latest.  Never raises: a lookup must not
    fail over this.  Blocks on disk, so call it in a thread from async code.
    """
    entry = {
        "lang": lang,
        "roots_per_source": source_roots,
        "paths_per_source": {source: paths[:MAX_PATHS_PER_SOURCE] for source, paths in source_paths.items()},
        "last_seen": time.strftime("%Y-%m-%d"),
    }
    try:
        with _lock:
            data = _load(path)
            if data.get(label) == entry:
                return
            # Last in the file, so that entries from the same day stay in order
            data.pop(label, None)
            data[label] = entry
            if len(data) > MAX_WARNINGS:
                by_age = sorted(data.items(), key=lambda item: str(item[1].get("last_seen", "")))
                data = dict(by_age[-MAX_WARNINGS:])
            path.parent.mkdir(parents=True, exist_ok=True)
            write_atomically(path, json.dumps(data, ensure_ascii=False, indent=2), durable=False)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Failed to write lookup warning for %r: %s", label, exc)
