"""Tests for scripts/clean_inventory_leak.py.

``inventory-md parse`` used to push an inventory line as it stood: its text as
the product name (notes on where an item was moved or why it was bought
included), ``mass:600g/3`` as the quantity, and ``price:EUR:2.45/6`` as a price
with no date, no shop and the pack count as its unit.  The script lists what
undoing that would change, and changes nothing in place.
"""

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).parents[1] / "scripts" / "clean_inventory_leak.py"
_spec = importlib.util.spec_from_file_location("clean_inventory_leak", _SCRIPT)
assert _spec is not None
assert _spec.loader is not None
clean = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = clean  # dataclasses look their module up there
_spec.loader.exec_module(clean)


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("Beef hash with liver (moved from food2 2026-01-02)", "Beef hash with liver"),
        ("Cocoa 250g (Corner Shop, kjøpt 2026-01-02)", "Cocoa 250g (Corner Shop)"),
        ("Beer can (5 of 16 bought)", "Beer can"),
        ("(was 2029-02, but starting to corrode) Goose liver pâté", "Goose liver pâté"),
        ("Duvet cover, yellow (bought by mistake — wanted a sheet)", "Duvet cover, yellow"),
        ("T-shirt (size L, made in Egypt, bought 2025-01-02)", "T-shirt (size L, made in Egypt)"),
        ("Luncheon meat (Corner Shop; printed best-before not legible)", "Luncheon meat (Corner Shop)"),
        ("Sanding sponge (medium, used)", "Sanding sponge (medium)"),
        # Descriptions, not notes
        ("Cleansing foam (Sweden)", "Cleansing foam (Sweden)"),
        ("CR2032 coin cells (10 pack)", "CR2032 coin cells (10 pack)"),
        ("Фиде с яйца / egg noodles (Corner Shop)", "Фиде с яйца / egg noodles (Corner Shop)"),
        ("Orange juice (no added sugar)", "Orange juice (no added sugar)"),
        ("Salmon fillet (skin removed)", "Salmon fillet (skin removed)"),
        ("Primer (rust converter)", "Primer (rust converter)"),
        ("Coffee (used in espresso)", "Coffee (used in espresso)"),
        ("Tea (3 packs)", "Tea (3 packs)"),
    ],
)
def test_strip_notes(name, expected) -> None:
    assert clean.strip_notes(name) == expected


def test_clean_entry_lists_every_change() -> None:
    entry = {
        "name": "Тоалетна хартия 2пл (moved from food2 2026-01-02)",
        "quantity": "600g/3",
        "prices": [
            {"currency": "EUR", "date": "2026-10-07", "price": 2.45, "shop": "Corner Shop", "unit": "pcs"},
            {"currency": "EUR", "date": None, "price": 2.45, "shop": None, "unit": "6"},
        ],
    }

    cleaned, changes = clean.clean_entry(entry)

    assert cleaned["name"] == "Тоалетна хартия 2пл"
    assert "quantity" not in cleaned
    assert cleaned["prices"] == entry["prices"][:1]
    assert [c[0] for c in changes] == ["name", "quantity", "price"]
    # The input is left alone
    assert entry["quantity"] == "600g/3"


@pytest.mark.parametrize("quantity", ["600g/6", "1kg/3"])
def test_averaged_quantity_is_removed_not_divided(quantity) -> None:
    """TOTAL/COUNT is an average over non-uniform items: no pack size can be read from it."""
    cleaned, changes = clean.clean_entry({"name": "x", "quantity": quantity})

    assert "quantity" not in cleaned
    assert changes == [("quantity", quantity, None)]


def test_clean_entry_leaves_a_clean_entry_alone() -> None:
    entry = {
        "name": "Egg noodles",
        "quantity": "200g",
        "prices": [{"date": "2026-11-16", "shop": "Corner Shop", "price": 1}],
    }

    assert clean.clean_entry(entry) == (entry, [])


def test_main_never_writes_the_input(tmp_path, capsys) -> None:
    db = tmp_path / "ean-db.json"
    db.write_text(json.dumps({"1": {"name": "a (moved from food2)", "quantity": "600g/3"}}))
    before = db.read_bytes()

    assert clean.main([str(db), "--no-history"]) == 0
    assert db.read_bytes() == before
    out = capsys.readouterr().out
    assert "1  name: 'a (moved from food2)' -> 'a'" in out
    assert "1 entries would change" in out
    assert "1  quantity: '600g/3' -> (removed)  SUSPICIOUS" in out

    assert clean.main([str(db), "--output", str(db)]) == 2
    assert db.read_bytes() == before


def test_main_writes_a_cleaned_copy(tmp_path) -> None:
    db = tmp_path / "ean-db.json"
    db.write_text(json.dumps({"1": {"name": "a", "quantity": "600g/3"}, "2": {"name": "b"}}))
    out = tmp_path / "clean.json"

    assert clean.main([str(db), "--no-history", "--output", str(out)]) == 0
    assert json.loads(out.read_text()) == {"1": {"name": "a"}, "2": {"name": "b"}}


def test_quantity_goes_back_to_the_one_before_the_leak() -> None:
    """1080g/12 was three 360 g packs split into twelve: dividing gives the wrong pack."""
    cleaned, changes = clean.clean_entry({"name": "rusks", "quantity": "1080g/12"}, earlier_quantity="360g")

    assert cleaned["quantity"] == "360g"
    assert changes == [("quantity", "1080g/12", "360g")]


def _versions(root: Path, *versions: dict) -> Path:
    """A git repository at *root* with one commit per version of its ean-db.json."""

    def git(*args: str) -> None:
        subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True)

    root.mkdir(exist_ok=True)
    git("init", "-q")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "test")
    db = root / "ean-db.json"
    for number, version in enumerate(versions):
        db.write_text(json.dumps(version))
        git("add", "ean-db.json")
        git("commit", "-q", "-m", str(number))
    return db


def test_history_holds_earlier_quantities_and_names(tmp_path) -> None:
    db = _versions(
        tmp_path / "repo",
        {"1": {"name": "rusks", "quantity": "360g"}, "2": {"quantity": "1kg/3"}, "3": "odd"},
        {"1": {"name": "rusks (moved from food2)", "quantity": "1080g/12"}, "2": {"quantity": "1kg/3"}},
    )

    history = clean.read_history(db)

    assert history["1"].quantity == "360g"
    assert history["1"].name_before("rusks (moved from food2)") == "rusks"
    assert history["2"].quantity is None


def test_history_ignores_the_git_environment_of_a_hook(tmp_path, monkeypatch) -> None:
    db = _versions(tmp_path / "repo", {"1": {"quantity": "360g"}})
    _versions(tmp_path / "other", {"1": {"quantity": "999g"}})
    monkeypatch.setenv("GIT_DIR", str(tmp_path / "other" / ".git"))

    assert clean.read_history(db)["1"].quantity == "360g"


def test_history_through_a_symlink(tmp_path) -> None:
    db = _versions(tmp_path / "repo", {"1": {"quantity": "360g"}})
    link = tmp_path / "link.json"
    link.symlink_to(db)

    assert clean.read_history(link)["1"].quantity == "360g"


def test_main_stops_without_history(tmp_path, capsys) -> None:
    """Every quantity that could have been restored would be removed instead."""
    db = tmp_path / "ean-db.json"
    db.write_text(json.dumps({"1": {"name": "a", "quantity": "600g/3"}}))
    out = tmp_path / "clean.json"

    assert clean.main([str(db), "--output", str(out)]) == 2
    assert not out.exists()
    assert "--no-history" in capsys.readouterr().err


def test_main_leaves_odd_entries_alone(tmp_path) -> None:
    odd = {"1": "text", "2": None, "3": {"name": None, "prices": ["x"]}}
    db = tmp_path / "ean-db.json"
    db.write_text(json.dumps(odd))
    out = tmp_path / "clean.json"

    assert clean.main([str(db), "--no-history", "--output", str(out)]) == 0
    assert json.loads(out.read_text()) == odd


def test_names_are_written_for_review_and_read_back(tmp_path, capsys) -> None:
    db = _versions(
        tmp_path / "repo",
        {"1": {"name": "Egg noodles 200g"}},
        {
            "1": {"name": "egg noodles (moved from food2)"},
            "2": {"name": "Pump (taken to the cabin)"},
            "3": {"name": "Plain name"},
        },
    )
    names = tmp_path / "names.txt"

    assert clean.main([str(db), "--write-names", str(names)]) == 0
    assert "2  REVIEW name: 'Pump (taken to the cabin)'" in capsys.readouterr().out
    text = names.read_text()
    assert "# before: Egg noodles 200g\n1\tegg noodles\n" in text
    assert "Plain name" not in text

    names.write_text(text.replace("1\tegg noodles", "1\tEgg noodles 200g").replace(" (taken to the cabin)\n", "\n"))
    out = tmp_path / "clean.json"
    assert clean.main([str(db), "--names", str(names), "--output", str(out)]) == 0
    assert {ean: e["name"] for ean, e in json.loads(out.read_text()).items()} == {
        "1": "Egg noodles 200g",
        "2": "Pump",
        "3": "Plain name",
    }


@pytest.mark.parametrize("line", ["1 no tab", "1\t ", "9\tnot in the database"])
def test_a_broken_names_file_is_refused(tmp_path, line) -> None:
    db = tmp_path / "ean-db.json"
    db.write_text(json.dumps({"1": {"name": "a"}}))
    names = tmp_path / "names.txt"
    names.write_text(line + "\n")

    assert clean.main([str(db), "--no-history", "--names", str(names)]) == 2
