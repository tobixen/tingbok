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


def record_lookup_warnings(
    path: Path, lang: str, conflicts: dict[str, tuple[dict[str, str], dict[str, list[str]]]]
) -> None:
    """Note in the JSON file *path* that the sources disagree about some labels.

    *conflicts* gives the root and the hierarchy paths per source for each
    label.  The file has one entry per label, the latest, and is written once
    for all of them.  Never raises: a lookup must not fail over this.  Blocks
    on disk, so call it in a thread from async code.
    """
    entries = {
        label: {
            "lang": lang,
            "roots_per_source": roots,
            "paths_per_source": {source: found[:MAX_PATHS_PER_SOURCE] for source, found in paths.items()},
            "last_seen": time.strftime("%Y-%m-%d"),
        }
        for label, (roots, paths) in conflicts.items()
    }
    try:
        with _lock:
            data = _load(path)
            changed = {label: entry for label, entry in entries.items() if data.get(label) != entry}
            if not changed:
                return
            for label, entry in changed.items():
                # Last in the file, so that entries from the same day stay in order
                data.pop(label, None)
                data[label] = entry
            if len(data) > MAX_WARNINGS:
                by_age = sorted(data.items(), key=lambda item: str(item[1].get("last_seen", "")))
                data = dict(by_age[-MAX_WARNINGS:])
            path.parent.mkdir(parents=True, exist_ok=True)
            write_atomically(path, json.dumps(data, ensure_ascii=False, indent=2), durable=False)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Failed to write lookup warnings for %s: %s", ", ".join(map(repr, conflicts)), exc)
