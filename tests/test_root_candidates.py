"""Tests for scripts/root_candidates.py.

The script reads the ``vocabulary.json`` an inventory was built with and lists
what surfaces as a top-level category without being one of the packaged
vocabulary's roots: the candidates to cut next as hierarchy dead ends.
"""

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

_SCRIPT = Path(__file__).parents[1] / "scripts" / "root_candidates.py"
_spec = importlib.util.spec_from_file_location("root_candidates", _SCRIPT)
assert _spec is not None
assert _spec.loader is not None
root_candidates = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = root_candidates  # dataclasses look their module up there
_spec.loader.exec_module(root_candidates)


def _concept(cid: str, label: str, broader: list[str], source: str = "tingbok") -> dict:
    return {"id": cid, "prefLabel": label, "broader": broader, "narrower": [], "source": source}


VOCAB = {
    "concepts": {
        "food": _concept("food", "Food", []),
        "particular": _concept("particular", "Particular", []),
        "endurant": _concept("endurant", "Endurant", ["particular"]),
        "widget-class": _concept("widget-class", "Widget Class", []),
        "mystery": _concept("mystery", "mystery", [], source="inventory"),
        "spanner": _concept("spanner", "Spanner", ["widget-class"]),
    },
    "roots": ["food", "particular", "widget-class", "mystery"],
}


def _ids(rows) -> list[str]:
    return [row.id for row in rows]


def test_lists_roots_that_are_neither_vocabulary_roots_nor_cut():
    rows = root_candidates.candidates(VOCAB, dead_ends={"particular"}, vocabulary_roots={"food"})

    assert _ids(rows) == ["endurant", "widget-class"]


def test_a_concept_held_up_only_by_dead_ends_counts_as_a_root():
    """vocabulary.json built before a cut still shows the cut class as parent."""
    rows = root_candidates.candidates(VOCAB, dead_ends={"particular"}, vocabulary_roots={"food"})

    endurant = next(row for row in rows if row.id == "endurant")
    assert endurant.why == "below a dead end"
    assert next(row for row in rows if row.id == "widget-class").descendants == 1


def test_once_cut_a_candidate_is_no_longer_listed():
    rows = root_candidates.candidates(VOCAB, dead_ends={"particular", "endurant"}, vocabulary_roots={"food"})

    assert _ids(rows) == ["widget-class"]


def test_runs_against_the_live_dead_end_list(tmp_path: Path):
    path = tmp_path / "vocabulary.json"
    path.write_text(json.dumps(VOCAB))

    out = subprocess.run([sys.executable, str(_SCRIPT), str(path)], check=True, capture_output=True, text=True).stdout

    assert "widget-class" in out
    assert "particular" not in out.split()
    assert "\tfood\t" not in out
