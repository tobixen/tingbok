"""The file of conflicting lookup answers: bounded, atomic, never fatal."""

import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import pytest

import tingbok.app as app_module
from tingbok import lookup_warnings
from tingbok.lookup_warnings import record_lookup_warnings

ROOTS = {"agrovoc": "livestock", "dbpedia": "household"}
PATHS = {"agrovoc": ["livestock/bedding"], "dbpedia": ["household/bedding"]}


def _read(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def record_lookup_warning(path, label, lang, roots, paths):
    record_lookup_warnings(path, lang, {label: (roots, paths)})


def test_repeated_warning_is_one_entry_and_one_write(tmp_path):
    path = tmp_path / "cache" / "warnings.json"
    record_lookup_warning(path, "bedding", "en", ROOTS, PATHS)
    entry = _read(path)["bedding"]
    assert entry.pop("last_seen")
    assert entry == {"lang": "en", "roots_per_source": ROOTS, "paths_per_source": PATHS}
    with patch.object(lookup_warnings, "write_atomically") as write:
        record_lookup_warning(path, "bedding", "en", ROOTS, PATHS)
    write.assert_not_called()


def test_file_is_bounded_and_drops_the_oldest(tmp_path, monkeypatch):
    monkeypatch.setattr(lookup_warnings, "MAX_WARNINGS", 3)
    path = tmp_path / "warnings.json"
    # An entry from before the language was recorded, seen most recently of the two
    old = {
        "recent": {"roots_per_source": ROOTS, "paths_per_source": PATHS, "last_seen": "2026-02-01"},
        "ancient": {"roots_per_source": ROOTS, "paths_per_source": PATHS, "last_seen": "2025-01-01"},
    }
    path.write_text(json.dumps(old), encoding="utf-8")
    record_lookup_warning(path, "a", "en", ROOTS, PATHS)
    record_lookup_warning(path, "b", "en", ROOTS, PATHS)
    assert list(_read(path)) == ["recent", "a", "b"]


def test_paths_per_source_are_bounded(tmp_path):
    path = tmp_path / "warnings.json"
    many = [f"livestock/{i}/bedding" for i in range(500)]
    record_lookup_warning(path, "bedding", "en", ROOTS, {**PATHS, "agrovoc": many})
    assert _read(path)["bedding"]["paths_per_source"]["agrovoc"] == many[: lookup_warnings.MAX_PATHS_PER_SOURCE]


def test_concurrent_warnings_are_all_kept(tmp_path):
    path = tmp_path / "warnings.json"
    labels = [f"label{i}" for i in range(40)]
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda label: record_lookup_warning(path, label, "en", ROOTS, PATHS), labels))
    assert set(_read(path)) == set(labels)
    assert [p.name for p in tmp_path.iterdir()] == ["warnings.json"]


@pytest.mark.parametrize("content", ["{trunc", "[]", '{"x": 1}'])
def test_broken_file_is_replaced(tmp_path, content):
    path = tmp_path / "warnings.json"
    path.write_text(content, encoding="utf-8")
    record_lookup_warning(path, "bedding", "en", ROOTS, PATHS)
    assert list(_read(path)) == ["bedding"]


def test_unreadable_file_is_left_alone(tmp_path):
    """An I/O error says nothing about the content, so it must not be thrown away."""
    path = tmp_path / "warnings.json"
    path.write_text('{"kept": {}}', encoding="utf-8")
    with patch.object(Path, "read_text", side_effect=PermissionError):
        record_lookup_warning(path, "bedding", "en", ROOTS, PATHS)
    assert list(_read(path)) == ["kept"]


@pytest.mark.anyio
async def test_lookup_survives_a_failing_warnings_file(client, tmp_path, monkeypatch, skos_cache_dir):
    blocker = tmp_path / "not-a-directory"
    blocker.write_text("")
    monkeypatch.setattr(app_module, "WARNINGS_PATH", blocker / "warnings.json")

    async def fake_fetch(label, source, lang):
        uri = f"http://example.com/{source}"
        root = ROOTS.get(source, "household")
        return {"uri": uri, "prefLabel": label}, [f"{root}/{label}"], [uri], {}

    monkeypatch.setattr(app_module, "_fetch_one_skos_source", fake_fetch)
    for name, value in (("get_labels", {}), ("get_alt_labels", {}), ("get_description", None)):
        monkeypatch.setattr(app_module.skos_service, name, lambda *a, _value=value, **kw: _value)
    with patch.object(lookup_warnings.logger, "warning") as logged:
        response = await client.get("/api/lookup/pool_blanket_xyzzy")
    assert response.status_code == 200
    logged.assert_called_once()
