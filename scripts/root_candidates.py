#!/usr/bin/env python3
"""List what surfaces as a top-level category in an inventory but should not.

Reads the ``vocabulary.json`` an inventory was built with (inventory-md writes
it next to the inventory) and prints every concept that is a root there
without being one of the packaged vocabulary's roots, skipping the ones a
hierarchy walk already cuts (``_HIERARCHY_DEAD_ENDS`` in
``tingbok.services.skos``).  A concept whose every parent is such a dead end
counts as a root too: a ``vocabulary.json`` built before a cut still shows
the cut class as its parent.

What is listed is either a real category the vocabulary lacks a parent for,
or an upper-ontology class from a source path (Wikidata's "endurant" and the
like): add the label of the latter to the dead-end list.

Usage:
    python scripts/root_candidates.py [--all] PATH/TO/vocabulary.json

Prints one tab-separated line per candidate: id, label, source, why, and the
number of concepts below it.  Only concepts tingbok answered with are listed
unless --all is given: the "inferred" ones are path prefixes inventory-md made
up, and follow from those.
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass
class Candidate:
    id: str
    label: str
    source: str
    why: str
    descendants: int


def _descendants(concepts: dict[str, Any], cid: str) -> int:
    children: dict[str, list[str]] = {}
    for key, concept in concepts.items():
        for parent in concept.get("broader") or []:
            children.setdefault(parent, []).append(key)
    seen: set[str] = set()
    todo = list(children.get(cid, []))
    while todo:
        key = todo.pop()
        if key not in seen:
            seen.add(key)
            todo.extend(children.get(key, []))
    return len(seen)


def candidates(
    vocab: dict[str, Any], dead_ends: set[str] | frozenset[str], vocabulary_roots: set[str]
) -> list[Candidate]:
    """The roots of *vocab* that are neither in *vocabulary_roots* nor cut."""
    concepts: dict[str, Any] = vocab["concepts"]

    def label(cid: str) -> str:
        return (concepts.get(cid, {}).get("prefLabel") or cid).lower()

    rows: list[Candidate] = []
    for cid, concept in concepts.items():
        if cid in vocabulary_roots or label(cid) in dead_ends:
            continue
        broader = concept.get("broader") or []
        if not broader:
            why = "root"
        elif all(label(parent) in dead_ends for parent in broader):
            why = "below a dead end"
        else:
            continue
        if concept.get("source") == "inventory":
            continue  # labels tingbok resolved to nothing: inventory-md's business
        rows.append(
            Candidate(
                cid, concept.get("prefLabel") or cid, concept.get("source") or "-", why, _descendants(concepts, cid)
            )
        )
    return sorted(rows, key=lambda row: row.id)


def _packaged_roots() -> set[str]:
    import yaml  # noqa: PLC0415

    path = Path(__file__).parents[1] / "src" / "tingbok" / "data" / "vocabulary.yaml"
    concepts = yaml.safe_load(path.read_text(encoding="utf-8"))["concepts"]
    return set(concepts.get("_root", {}).get("narrower") or [])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("vocabulary_json", type=Path)
    parser.add_argument("--all", action="store_true", help="also list inferred path prefixes")
    args = parser.parse_args()

    from tingbok.services.skos import _HIERARCHY_DEAD_ENDS  # noqa: PLC0415

    vocab = json.loads(args.vocabulary_json.read_text(encoding="utf-8"))
    for row in candidates(vocab, _HIERARCHY_DEAD_ENDS, _packaged_roots()):
        if row.source != "tingbok" and not args.all:
            continue
        print(f"{row.id}\t{row.label}\t{row.source}\t{row.why}\t{row.descendants}")


if __name__ == "__main__":
    main()
