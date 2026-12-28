"""Label lookups are cached in ``lookup/``, beside ``skos/`` and ``ean/``."""

import asyncio
import json
import os
import shutil
import time
from pathlib import Path
from unittest.mock import patch

import pytest

import tingbok.app as app_module
from tingbok import cli
from tingbok.services import off as off_service
from tingbok.services import skos as skos_service

KEY = "concept:agrovoc:en:potatoes"
CONCEPT = {"uri": "http://example.com/potatoes", "prefLabel": "potatoes", "source": "agrovoc", "broader": []}
needs_permissions = pytest.mark.skipif(os.geteuid() == 0, reason="root ignores directory permissions")


@pytest.fixture
def lookup_dir(skos_cache_dir: Path) -> Path:
    """The lookup cache directory (not created) belonging to ``skos_cache_dir``."""
    return skos_cache_dir.parent / "lookup"


def _write_entry(directory: Path, key: str = KEY, cached_at: float | None = None, **data) -> Path:
    path = skos_service._get_cache_path(directory, key)
    now = time.time()
    entry = {**CONCEPT, **data, "_cache_key": key, "_cached_at": cached_at or now - 1000, "_last_accessed": now}
    path.write_text(json.dumps(entry), encoding="utf-8")
    return path


@pytest.fixture
def old_entry(skos_cache_dir: Path) -> Path:
    """A concept entry where releases before the split wrote it."""
    return _write_entry(skos_cache_dir)


def _lookup(skos_dir: Path, label: str = "potatoes") -> dict | None:
    return skos_service.lookup_concept(label, "en", "agrovoc", skos_dir)


def _read(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


# --- after the service has started --------------------------------------------


def test_new_lookup_is_cached_in_lookup_dir(skos_cache_dir, lookup_dir):
    skos_service.move_lookups(skos_cache_dir)
    with patch.object(skos_service, "_upstream_lookup", side_effect=[(CONCEPT, False), (None, False)]) as upstream:
        for _ in range(2):
            assert _lookup(skos_cache_dir)["uri"] == CONCEPT["uri"]
            assert _lookup(skos_cache_dir, "xyzzy") is None
    assert upstream.call_count == 2
    assert {p.name for p in lookup_dir.iterdir()} == {
        "_not_found.json",
        skos_service._get_cache_path(lookup_dir, KEY).name,
    }
    assert not list(skos_cache_dir.iterdir())


def test_start_moves_lookups_only_and_unchanged(skos_cache_dir, lookup_dir, old_entry):
    before = old_entry.read_bytes()
    labels = _write_entry(skos_cache_dir, "labels:agrovoc:0123456789abcdef")
    off = _write_entry(skos_cache_dir, "concept:off:en:potatoes", uri="off:en:potatoes")
    index = skos_cache_dir / "_not_found.json"
    index.write_text(json.dumps({"entries": {"concept:agrovoc:en:xyzzy": {"cached_at": time.time()}}}))
    skos_service.move_lookups(skos_cache_dir)
    assert [p.name for p in skos_cache_dir.iterdir()] == [labels.name]
    assert (lookup_dir / old_entry.name).read_bytes() == before
    assert (lookup_dir / off.name).exists()
    with patch.object(skos_service, "_upstream_lookup") as upstream:
        assert _lookup(skos_cache_dir)["uri"] == CONCEPT["uri"]
        assert _lookup(skos_cache_dir, "xyzzy") is None
        # The taxonomy is unavailable in tests, so only the cache can answer
        assert off_service.lookup_concept("potatoes", "en", skos_cache_dir)["uri"] == "off:en:potatoes"
    upstream.assert_not_called()


def test_moving_parses_only_entries_in_both_places(skos_cache_dir, lookup_dir, old_entry):
    with patch.object(skos_service.json, "load", side_effect=AssertionError("parsed")):
        skos_service.move_lookups(skos_cache_dir)
        skos_service.move_lookups(skos_cache_dir)  # nothing left to do
    assert (lookup_dir / old_entry.name).exists()


@pytest.mark.parametrize("newer", ["old place", "new place"])
def test_newer_entry_wins_when_in_both_places(skos_cache_dir, lookup_dir, newer):
    """As after an interrupted copy, or a rollback and an upgrade."""
    lookup_dir.mkdir()
    old = _write_entry(skos_cache_dir, cached_at=2000.0 if newer == "old place" else 500.0, prefLabel="old place")
    new = _write_entry(lookup_dir, cached_at=1000.0, prefLabel="new place")
    skos_service.move_lookups(skos_cache_dir)
    assert not old.exists()
    assert _read(new)["prefLabel"] == newer


def test_truncated_copy_does_not_win(skos_cache_dir, lookup_dir, old_entry):
    lookup_dir.mkdir()
    (lookup_dir / old_entry.name).write_text('{"uri": ')
    skos_service.move_lookups(skos_cache_dir)
    assert _read(lookup_dir / old_entry.name)["uri"] == CONCEPT["uri"]


def test_not_found_indexes_are_merged(skos_cache_dir, lookup_dir):
    lookup_dir.mkdir()
    old, new = ({"a": {"cached_at": 5}, "b": {"cached_at": 5}}, {"b": {"cached_at": 9}, "c": {"cached_at": 9}})
    (skos_cache_dir / "_not_found.json").write_text(json.dumps({"entries": old}))
    (lookup_dir / "_not_found.json").write_text(json.dumps({"entries": new}))
    skos_service.move_lookups(skos_cache_dir)
    assert _read(lookup_dir / "_not_found.json")["entries"] == {**old, **new}
    assert not (skos_cache_dir / "_not_found.json").exists()


@needs_permissions
def test_entry_that_cannot_be_moved_is_copied(skos_cache_dir, lookup_dir, old_entry):
    _write_entry(skos_cache_dir, "concept:agrovoc:en:carrots")
    skos_cache_dir.chmod(0o555)
    try:
        with patch.object(skos_service.logger, "warning") as warning:
            skos_service.move_lookups(skos_cache_dir)
        with patch.object(skos_service, "_upstream_lookup") as upstream:
            assert _lookup(skos_cache_dir)
            assert _lookup(skos_cache_dir, "carrots")
        upstream.assert_not_called()
    finally:
        skos_cache_dir.chmod(0o755)
    warning.assert_called_once()
    # The copy left behind is not refreshed or counted as well
    assert old_entry.exists()
    assert skos_service._find_oldest_cache_entry(skos_cache_dir)[0].parent == lookup_dir
    assert skos_service.cache_stats(skos_cache_dir)["concept_count"] == 2


def test_two_processes_starting_together(skos_cache_dir, lookup_dir, old_entry):
    """The other process moves the entry just before this one does."""
    real_move = shutil.move

    def move(src, dst):
        real_move(src, dst)
        return real_move(src, dst)

    with patch("shutil.move", side_effect=move), patch.object(skos_service.logger, "warning") as warning:
        skos_service.move_lookups(skos_cache_dir)
    warning.assert_not_called()
    assert (lookup_dir / old_entry.name).exists()


def test_lookup_dir_made_by_root_gets_the_owner_of_skos(skos_cache_dir, lookup_dir):
    owner = skos_cache_dir.stat()
    with patch("os.geteuid", return_value=0), patch("os.chown") as chown:
        skos_service.move_lookups(skos_cache_dir)
        skos_service.move_lookups(skos_cache_dir)
    chown.assert_called_once_with(lookup_dir, owner.st_uid, owner.st_gid)


@pytest.mark.anyio
@pytest.mark.usefixtures("_no_background_tasks")
async def test_service_start_moves_the_lookups(lookup_dir, old_entry):
    async with app_module.lifespan(app_module.app):
        assert (lookup_dir / old_entry.name).exists()
        assert not old_entry.exists()


# --- without a service start, or without permissions --------------------------


def test_cli_before_the_first_start_uses_the_old_place(skos_cache_dir, lookup_dir, old_entry):
    """And makes no lookup/, which a command run as root would own."""
    with patch.object(skos_service, "_upstream_lookup", return_value=(CONCEPT, False)) as upstream:
        assert _lookup(skos_cache_dir)
        upstream.assert_not_called()
        _lookup(skos_cache_dir, "carrots")
    assert not lookup_dir.exists()
    assert cli._requeue_cache(skos_cache_dir, {"agrovoc"}, time.time() + 1, max_age=86400)[0] == 2
    assert skos_service.cache_stats(skos_cache_dir)["concept_count"] == 2


@needs_permissions
@pytest.mark.parametrize("mode", [0o555, 0o000])
def test_old_place_is_used_when_lookup_dir_is_not_writable(skos_cache_dir, lookup_dir, old_entry, mode):
    """Not even an unusable lookup dir may cause a refetch on every lookup."""
    lookup_dir.mkdir()
    lookup_dir.chmod(mode)
    try:
        with patch.object(skos_service.logger, "warning") as warning:
            skos_service.move_lookups(skos_cache_dir)
            with patch.object(skos_service, "_upstream_lookup", side_effect=[(CONCEPT, False), (None, False)]):
                for _ in range(2):
                    assert _lookup(skos_cache_dir)
                    assert _lookup(skos_cache_dir, "carrots")
                    assert _lookup(skos_cache_dir, "xyzzy") is None
        warning.assert_called_once()
    finally:
        lookup_dir.chmod(0o755)
    assert old_entry.exists()


@needs_permissions
def test_client_that_can_write_nothing_reads_the_lookup_dir(skos_cache_dir, lookup_dir, old_entry):
    skos_service.move_lookups(skos_cache_dir)
    for directory in (skos_cache_dir, lookup_dir):
        directory.chmod(0o555)
    try:
        with patch.object(skos_service, "_upstream_lookup") as upstream:
            assert _lookup(skos_cache_dir)
        upstream.assert_not_called()
    finally:
        for directory in (skos_cache_dir, lookup_dir):
            directory.chmod(0o755)


@needs_permissions
def test_lookup_works_when_no_cache_dir_can_be_entered(skos_cache_dir, lookup_dir):
    lookup_dir.mkdir()
    for directory in (skos_cache_dir, lookup_dir):
        directory.chmod(0o000)
    try:
        with patch.object(skos_service, "_upstream_lookup", side_effect=[(CONCEPT, False), (None, False)]):
            assert _lookup(skos_cache_dir) == CONCEPT
            assert _lookup(skos_cache_dir, "xyzzy") is None
    finally:
        for directory in (skos_cache_dir, lookup_dir):
            directory.chmod(0o755)


# --- background refresh and maintenance ---------------------------------------


def test_lookup_during_a_refresh_does_not_orphan_the_fresh_data(skos_cache_dir, lookup_dir, old_entry):
    skos_service.move_lookups(skos_cache_dir)

    def upstream(*_args):
        _lookup(skos_cache_dir)  # a request for the same label, served from the cache
        return {**CONCEPT, "prefLabel": "fresh"}, False

    path, _ = skos_service._find_oldest_cache_entry(skos_cache_dir)
    with patch.object(skos_service, "_upstream_lookup", side_effect=upstream):
        assert skos_service._refresh_entry(path, skos_cache_dir)
    assert _lookup(skos_cache_dir)["prefLabel"] == "fresh"
    assert not list(skos_cache_dir.iterdir())


def test_lookup_during_requeue_does_not_orphan_the_requeued_entry(skos_cache_dir, lookup_dir, old_entry):
    skos_service.move_lookups(skos_cache_dir)

    def uniform(*_args):
        _lookup(skos_cache_dir)
        return 0

    with patch("random.uniform", side_effect=uniform):
        assert cli._requeue_cache(skos_cache_dir, {"agrovoc"}, time.time(), max_age=86400)[0] == 1
    assert not list(skos_cache_dir.iterdir())
    assert _read(lookup_dir / old_entry.name)["_cached_at"] == pytest.approx(time.time() - 86400, abs=60)


@needs_permissions
@pytest.mark.anyio
@pytest.mark.parametrize("locked_name", ["skos", "lookup"])
async def test_refresh_loop_passes_over_entries_it_cannot_write(skos_cache_dir, lookup_dir, locked_name):
    """The oldest entry is in the locked directory; the other one gets its turn, and only that."""
    lookup_dir.mkdir()
    uri = "http://example.com/labels"
    ages = {"skos": 2000.0, "lookup": 2000.0, locked_name: 1000.0}
    _write_entry(lookup_dir, cached_at=ages["lookup"])
    labels = _write_entry(skos_cache_dir, "labels:agrovoc:0123456789abcdef", ages["skos"], uri=uri, labels={"en": "x"})
    locked = skos_cache_dir.parent / locked_name
    locked.chmod(0o555)
    try:
        with (
            patch.object(skos_service, "_upstream_lookup", return_value=(CONCEPT, False)) as lookup,
            patch.object(skos_service, "_upstream_get_labels", return_value={"en": "x"}) as get_labels,
            patch.object(skos_service, "_refresh_backoff", return_value=0.0),
            patch.object(skos_service.logger, "warning") as warning,
        ):
            assert not skos_service._refresh_entry(next(locked.glob("*.json")), skos_cache_dir)
            task = asyncio.create_task(skos_service.cache_refresh_loop(skos_cache_dir, 86400.0))
            await asyncio.sleep(0.5)
            task.cancel()
    finally:
        locked.chmod(0o755)
    counts = {"skos": get_labels.call_count, "lookup": lookup.call_count}
    assert counts == {"skos": 1, "lookup": 1, locked_name: 0}
    warning.assert_called_once()
    assert labels.exists()


@pytest.mark.anyio
async def test_health_age_includes_lookup_dir(client, skos_cache_dir, lookup_dir):
    lookup_dir.mkdir()
    (lookup_dir / "concept_x.json").write_text(json.dumps({"_cached_at": time.time() - 5 * 86400}))
    health = (await client.get("/health")).json()
    assert health["cache_oldest_entry_age_days"] == pytest.approx(5, abs=0.1)
    assert health["paths"]["lookup_cache"] == str(lookup_dir)


def test_prune_covers_lookup_dir(skos_cache_dir, lookup_dir):
    lookup_dir.mkdir()
    path = skos_service._get_cache_path(lookup_dir, KEY)
    path.write_text(json.dumps({**CONCEPT, "_cached_at": 1000.0}), encoding="utf-8")
    argv = ["tingbok", "prune-cache", "--cache-dir", str(skos_cache_dir.parent)]
    with patch("sys.argv", argv), pytest.raises(SystemExit):
        cli.main()
    assert not path.exists()
