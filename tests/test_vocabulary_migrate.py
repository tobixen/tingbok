"""Tests for reconciling a ``TINGBOK_DATA_DIR`` vocabulary against the packaged one.

A deployment whose data dir lies outside the checkout gets ``vocabulary.yaml``
seeded from the packaged copy once.  Without a reconciliation step, fixes to
the packaged vocabulary never reach it.  The step is a three-way merge per
concept, with the packaged copy the data dir last saw as the base: a concept
the deployment has not touched follows the packaged one, a concept it has
touched keeps the deployment's version.
"""

import os
import shutil
import subprocess
import time
from pathlib import Path

import pytest
import yaml

import tingbok.app as app_module
from tingbok.vocabulary_migrate import base_path_for, reconcile_vocabulary

HEADER = "# a comment the deployment's copy keeps\n"


def _write(path: Path, concepts: dict, header: str = "") -> None:
    path.write_text(header + yaml.safe_dump({"concepts": concepts}, sort_keys=False))


def _concepts(path: Path) -> dict:
    return yaml.safe_load(path.read_text())["concepts"]


@pytest.fixture
def files(tmp_path: Path) -> tuple[Path, Path, Path]:
    packaged = tmp_path / "pkg" / "vocabulary.yaml"
    packaged.parent.mkdir()
    data = tmp_path / "data" / "vocabulary.yaml"
    data.parent.mkdir()
    return packaged, data, base_path_for(data)


BASE = {
    "food": {"prefLabel": "Food"},
    "tools": {"prefLabel": "Tools"},
    "spanner": {"prefLabel": "Spaner", "broader": ["tools"]},
}


def test_an_untouched_concept_follows_the_packaged_fix(files):
    packaged, data, base = files
    _write(base, BASE)
    _write(data, BASE, HEADER)
    _write(packaged, {**BASE, "spanner": {"prefLabel": "Spanner", "broader": ["tools"]}})

    result = reconcile_vocabulary(packaged, data)

    assert _concepts(data)["spanner"]["prefLabel"] == "Spanner"
    assert result.updated == ["spanner"]
    assert data.read_text().startswith(HEADER)


def test_a_new_packaged_concept_is_added(files):
    packaged, data, base = files
    _write(base, BASE)
    _write(data, BASE)
    _write(packaged, {**BASE, "hammer": {"prefLabel": "Hammer", "broader": ["tools"]}})

    result = reconcile_vocabulary(packaged, data)

    assert _concepts(data)["hammer"] == {"prefLabel": "Hammer", "broader": ["tools"]}
    assert result.added == ["hammer"]


def test_a_concept_dropped_from_the_packaged_copy_is_dropped(files):
    packaged, data, base = files
    _write(base, BASE)
    _write(data, BASE)
    _write(packaged, {k: v for k, v in BASE.items() if k != "spanner"})

    result = reconcile_vocabulary(packaged, data)

    assert "spanner" not in _concepts(data)
    assert result.removed == ["spanner"]


def test_a_concept_the_deployment_edited_keeps_its_edit(files):
    """Both sides changed it: the deployment's runtime write wins, and says so."""
    packaged, data, base = files
    _write(base, BASE)
    local = {"prefLabel": "Spaner", "broader": ["tools"], "source_uris": ["https://www.wikidata.org/wiki/Q1"]}
    _write(data, {**BASE, "spanner": local})
    _write(packaged, {**BASE, "spanner": {"prefLabel": "Spanner", "broader": ["tools"]}})

    result = reconcile_vocabulary(packaged, data)

    assert _concepts(data)["spanner"] == local
    assert result.conflicts == ["spanner"]
    assert result.updated == []


def test_an_edit_the_packaged_copy_did_not_touch_is_kept(files):
    packaged, data, base = files
    _write(base, BASE)
    local = {"prefLabel": "Food", "source_uris": ["off:en:foods"]}
    _write(data, {**BASE, "food": local, "local-only": {"prefLabel": "Mine"}})
    _write(packaged, BASE)

    result = reconcile_vocabulary(packaged, data)

    assert _concepts(data)["food"] == local
    assert _concepts(data)["local-only"] == {"prefLabel": "Mine"}
    assert not result.changed


def test_the_base_is_advanced_to_the_packaged_copy(files):
    packaged, data, base = files
    _write(base, BASE)
    _write(data, BASE)
    _write(packaged, {**BASE, "hammer": {"prefLabel": "Hammer"}})

    reconcile_vocabulary(packaged, data)

    assert base.read_text() == packaged.read_text()


def test_without_a_base_only_missing_concepts_are_added(files):
    """A data dir seeded before reconciliation existed has no base to compare with.

    A difference could then be a packaged fix or a runtime write, and nothing
    tells which: overwriting would lose a write, so only concepts the data
    dir lacks altogether are taken.  The base is recorded for the next time.
    """
    packaged, data, base = files
    _write(data, BASE)
    _write(packaged, {**BASE, "spanner": {"prefLabel": "Spanner"}, "hammer": {"prefLabel": "Hammer"}})

    result = reconcile_vocabulary(packaged, data)

    assert _concepts(data)["spanner"] == BASE["spanner"]
    assert _concepts(data)["hammer"] == {"prefLabel": "Hammer"}
    assert result.added == ["hammer"]
    assert result.updated == []
    assert base.read_text() == packaged.read_text()


def test_an_unchanged_data_file_is_not_rewritten(files):
    packaged, data, base = files
    _write(base, BASE)
    _write(data, BASE, HEADER)
    _write(packaged, BASE)
    before = data.stat().st_mtime_ns

    result = reconcile_vocabulary(packaged, data)

    assert not result.changed
    assert data.stat().st_mtime_ns == before


def test_the_data_file_being_the_packaged_file_is_a_no_op(tmp_path):
    """tingbok.plann.no points TINGBOK_DATA_DIR at the checkout's own data."""
    packaged = tmp_path / "vocabulary.yaml"
    _write(packaged, BASE)

    result = reconcile_vocabulary(packaged, packaged)

    assert not result.changed
    assert not base_path_for(packaged).exists()


def test_a_new_concept_lands_next_to_its_packaged_neighbour(files):
    packaged, data, base = files
    _write(base, BASE)
    _write(data, BASE)
    _write(
        packaged,
        {
            "food": BASE["food"],
            "tools": BASE["tools"],
            "hammer": {"prefLabel": "Hammer"},
            "spanner": BASE["spanner"],
        },
    )

    reconcile_vocabulary(packaged, data)

    assert list(_concepts(data)) == ["food", "tools", "hammer", "spanner"]


def test_bootstrap_records_the_base(tmp_path, monkeypatch: pytest.MonkeyPatch):
    """A freshly seeded data dir starts with a base, so its first upgrade is a full merge."""
    data_dir = tmp_path / "data"
    monkeypatch.setattr(app_module, "_DATA_BASE", data_dir)
    monkeypatch.setattr(app_module, "VOCABULARY_PATH", data_dir / "vocabulary.yaml")

    app_module.bootstrap_data_dir()

    packaged = Path(app_module.__file__).parent / "data" / "vocabulary.yaml"
    assert base_path_for(data_dir / "vocabulary.yaml").read_text() == packaged.read_text()


def test_the_service_reconciles_an_existing_data_dir(tmp_path, monkeypatch: pytest.MonkeyPatch):
    """Only the service reconciles: it owns the file's writes.

    The embedded entry point seeds a missing file but leaves an existing one
    alone, so a client on the service's own host never races its writes.
    """
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _write(data_dir / "vocabulary.yaml", {"local-only": {"prefLabel": "Mine"}})
    monkeypatch.setattr(app_module, "_DATA_BASE", data_dir)
    monkeypatch.setattr(app_module, "VOCABULARY_PATH", data_dir / "vocabulary.yaml")
    monkeypatch.setattr(app_module, "_git_commit_data", lambda *a, **k: None)

    app_module.bootstrap_data_dir()
    assert list(_concepts(data_dir / "vocabulary.yaml")) == ["local-only"]

    app_module.reconcile_data_dir()

    concepts = _concepts(data_dir / "vocabulary.yaml")
    assert "local-only" in concepts
    assert "food" in concepts


def test_a_conflict_is_reported_again_until_it_is_resolved(files, caplog: pytest.LogCaptureFixture):
    """The base keeps the old entry of a conflicting concept.

    Advancing it would make the next startup see the packaged copy as
    unchanged, and the data dir's version would then win silently, for good.
    """
    packaged, data, base = files
    _write(base, BASE)
    local = {"prefLabel": "Spaner", "broader": ["tools"], "altLabel": {"en": ["wrench"]}}
    _write(data, {**BASE, "spanner": local})
    _write(packaged, {**BASE, "spanner": {"prefLabel": "Spanner", "broader": ["tools"]}})

    reconcile_vocabulary(packaged, data)
    caplog.clear()
    result = reconcile_vocabulary(packaged, data)

    assert result.conflicts == ["spanner"]
    assert "spanner" in caplog.text
    assert _concepts(base)["spanner"] == BASE["spanner"]


def test_a_packaged_removal_of_an_edited_concept_keeps_the_edit(files):
    packaged, data, base = files
    _write(base, BASE)
    local = {"prefLabel": "Spaner", "broader": ["tools"], "altLabel": {"en": ["wrench"]}}
    _write(data, {**BASE, "spanner": local})
    _write(packaged, {k: v for k, v in BASE.items() if k != "spanner"})

    result = reconcile_vocabulary(packaged, data)

    assert _concepts(data)["spanner"] == local
    assert result.conflicts == ["spanner"]


def test_a_local_removal_of_a_packaged_fix_stays_removed(files):
    packaged, data, base = files
    _write(base, BASE)
    _write(data, {k: v for k, v in BASE.items() if k != "spanner"})
    _write(packaged, {**BASE, "spanner": {"prefLabel": "Spanner", "broader": ["tools"]}})

    result = reconcile_vocabulary(packaged, data)

    assert "spanner" not in _concepts(data)
    assert result.conflicts == ["spanner"]


def test_null_concepts_in_the_data_file_take_the_packaged_ones(files):
    packaged, data, base = files
    data.write_text("concepts:\n")
    _write(packaged, BASE)

    result = reconcile_vocabulary(packaged, data)

    assert _concepts(data) == BASE
    assert sorted(result.added) == sorted(BASE)


def test_an_identical_base_is_not_rewritten(files):
    """A read-only data dir must not stop the service from starting."""
    packaged, data, base = files
    _write(base, BASE)
    _write(data, BASE)
    _write(packaged, BASE)
    before = base.stat().st_mtime_ns

    result = reconcile_vocabulary(packaged, data)

    assert not result.base_written
    assert base.stat().st_mtime_ns == before


SECTIONED = """\
concepts:
  # == Food ==
  food:
    prefLabel: Food  # the top
  # == Tools ==
  tools:
    prefLabel: Tools
  spanner:
    prefLabel: Spaner
    broader: [tools]
  # == Boat ==
  boat:
    prefLabel: Boat
"""


def _sectioned(**replace: str) -> str:
    text = SECTIONED
    for old, new in replace.items():
        text = text.replace(old, new)
    return text


@pytest.mark.parametrize(
    ("packaged_text", "expected"),
    [
        pytest.param(
            _sectioned(**{"  # == Boat ==\n": "  hammer:\n    prefLabel: Hammer\n  # == Boat ==\n"}),
            _sectioned(**{"  # == Boat ==\n": "  hammer:\n    prefLabel: Hammer\n  # == Boat ==\n"}),
            id="add",
        ),
        pytest.param(
            _sectioned(Spaner="Spanner"),
            _sectioned(Spaner="Spanner"),
            id="update",
        ),
        pytest.param(
            _sectioned(**{"  spanner:\n    prefLabel: Spaner\n    broader: [tools]\n": ""}),
            _sectioned(**{"  spanner:\n    prefLabel: Spaner\n    broader: [tools]\n": ""}),
            id="remove",
        ),
        pytest.param(
            _sectioned(**{"  food:\n    prefLabel: Food  # the top\n": ""}),
            _sectioned(**{"  food:\n    prefLabel: Food  # the top\n": ""}),
            id="remove-first",
        ),
    ],
)
def test_section_comments_stay_where_they_were(files, packaged_text: str, expected: str):
    """A comment above a concept stays above it, once, whatever the merge does around it."""
    packaged, data, base = files
    base.write_text(SECTIONED)
    data.write_text(SECTIONED)
    packaged.write_text(packaged_text)

    reconcile_vocabulary(packaged, data)

    assert data.read_text() == expected


def test_a_section_comment_only_in_the_packaged_copy_is_not_copied(files):
    packaged, data, base = files
    base.write_text(SECTIONED)
    data.write_text(SECTIONED)
    packaged.write_text(SECTIONED + "  # == Packaged only ==\n  anchor:\n    prefLabel: Anchor\n")

    reconcile_vocabulary(packaged, data)

    assert data.read_text() == SECTIONED + "  anchor:\n    prefLabel: Anchor\n"


@pytest.fixture
def service_data_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    monkeypatch.setattr(app_module, "_DATA_BASE", data_dir)
    monkeypatch.setattr(app_module, "VOCABULARY_PATH", data_dir / "vocabulary.yaml")
    return data_dir


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, text=True).stdout


def test_the_merge_is_committed_on_its_own_with_its_base(service_data_dir: Path):
    """The merge commit carries the base, says what it is, and nothing else pending."""
    data_dir = service_data_dir
    _git(data_dir, "init")
    _git(data_dir, "config", "user.email", "test@localhost")
    _git(data_dir, "config", "user.name", "Test")
    _write(data_dir / "vocabulary.yaml", {"local-only": {"prefLabel": "Mine"}})
    (data_dir / "ean-db.json").write_text("{}")
    _git(data_dir, "add", ".")
    _git(data_dir, "commit", "-m", "initial")
    (data_dir / "ean-db.json").write_text('{"pending": 1}')
    _git(data_dir, "add", "ean-db.json")

    app_module.reconcile_data_dir()

    committed = _git(data_dir, "show", "--name-only", "--format=%s", "HEAD").split()
    assert "vocabulary.yaml" in committed
    assert ".vocabulary.packaged.yaml" in committed
    assert "ean-db.json" not in committed
    assert "packaged vocabulary" in _git(data_dir, "log", "-1", "--format=%s")
    assert _git(data_dir, "status", "--porcelain", "ean-db.json").strip(), "the pending change stays pending"


def test_a_bootstrapped_base_is_committed(service_data_dir: Path):
    data_dir = service_data_dir
    _git(data_dir, "init")
    _git(data_dir, "config", "user.email", "test@localhost")
    _git(data_dir, "config", "user.name", "Test")

    app_module.bootstrap_data_dir()
    app_module.reconcile_data_dir()

    assert ".vocabulary.packaged.yaml" in _git(data_dir, "ls-files")


def test_a_failing_reconcile_does_not_stop_the_service(service_data_dir: Path, caplog: pytest.LogCaptureFixture):
    data_dir = service_data_dir
    _write(data_dir / "vocabulary.yaml", BASE)
    base_path_for(data_dir / "vocabulary.yaml").write_text("concepts: [unclosed\n")

    app_module.reconcile_data_dir()

    assert "reconcile" in caplog.text.lower()


@pytest.mark.skipif(os.geteuid() == 0, reason="root writes to a read-only dir anyway")
def test_a_read_only_data_dir_does_not_stop_the_service(service_data_dir: Path, monkeypatch: pytest.MonkeyPatch):
    data_dir = service_data_dir
    _write(data_dir / "vocabulary.yaml", {"local-only": {"prefLabel": "Mine"}})
    data_dir.chmod(0o555)
    try:
        app_module.reconcile_data_dir()
    finally:
        data_dir.chmod(0o755)


@pytest.mark.anyio
@pytest.mark.usefixtures("_no_background_tasks")
async def test_the_lifespan_reconciles_before_loading(monkeypatch: pytest.MonkeyPatch):
    calls: list[str] = []
    monkeypatch.setattr(app_module, "reconcile_data_dir", lambda: calls.append("reconcile"))
    real_load = app_module._load_vocabulary

    def load():
        calls.append("load")
        return real_load()

    monkeypatch.setattr(app_module, "_load_vocabulary", load)

    async with app_module.lifespan(app_module.app):
        pass

    assert calls[:2] == ["reconcile", "load"]


def _fake_git(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, script: str | None) -> None:
    """Make *script* the only ``git`` on the PATH; with ``None`` there is none."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    if script is not None:
        git = bin_dir / "git"
        git.write_text(script)
        git.chmod(0o755)
    monkeypatch.setenv("PATH", str(bin_dir))


@pytest.mark.anyio
@pytest.mark.usefixtures("_no_background_tasks")
@pytest.mark.parametrize("has_base", [False, True])
async def test_the_service_starts_and_stops_without_git(
    service_data_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    has_base: bool,
):
    """The merge is done, only not committed, both when it changes something and when not."""
    data = service_data_dir / "vocabulary.yaml"
    if has_base:
        app_module.bootstrap_data_dir()
    else:
        _write(data, {"local-only": {"prefLabel": "Mine"}})
    _fake_git(tmp_path, monkeypatch, None)

    async with app_module.lifespan(app_module.app):
        assert "food" in app_module.vocabulary

    assert "food" in _concepts(data)
    assert "auto-commit" in caplog.text


def test_a_blocking_git_does_not_hang_the_startup(
    service_data_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
):
    _write(service_data_dir / "vocabulary.yaml", {"local-only": {"prefLabel": "Mine"}})
    _fake_git(tmp_path, monkeypatch, f"#!/bin/sh\nexec {shutil.which('sleep')} 10\n")
    monkeypatch.setattr(app_module, "_GIT_TIMEOUT_SECONDS", 0.2, raising=False)

    start = time.monotonic()
    app_module.reconcile_data_dir()

    assert time.monotonic() - start < 5
    assert "auto-commit" in caplog.text
    assert "food" in _concepts(service_data_dir / "vocabulary.yaml")


def test_a_git_stopped_for_blocking_leaves_no_lock(service_data_dir: Path, monkeypatch: pytest.MonkeyPatch):
    """Killed outright, git would leave an ``index.lock`` that fails every later commit."""
    data_dir = service_data_dir
    _git(data_dir, "init")
    _git(data_dir, "config", "user.email", "test@localhost")
    _git(data_dir, "config", "user.name", "Test")
    _write(data_dir / "vocabulary.yaml", {"local-only": {"prefLabel": "Mine"}})
    hook = data_dir / ".git" / "hooks" / "pre-commit"
    hook.parent.mkdir(exist_ok=True)
    hook.write_text("#!/bin/sh\ntouch .git/hook-ran\nexec sleep 10\n")
    hook.chmod(0o755)
    monkeypatch.setattr(app_module, "_GIT_TIMEOUT_SECONDS", 2, raising=False)

    start = time.monotonic()
    app_module.reconcile_data_dir()

    assert time.monotonic() - start < 9
    assert (data_dir / ".git" / "hook-ran").exists()
    assert not (data_dir / ".git" / "index.lock").exists()


@pytest.fixture
def git_data_dir(service_data_dir: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A data dir in git with one commit, and no client addresses pending."""
    data_dir = service_data_dir
    _git(data_dir, "init")
    _git(data_dir, "config", "user.email", "test@localhost")
    _git(data_dir, "config", "user.name", "Test")
    _write(data_dir / "vocabulary.yaml", BASE)
    _git(data_dir, "add", ".")
    _git(data_dir, "commit", "-m", "initial")
    monkeypatch.setattr(app_module, "_pending_commit_ips", set())
    return data_dir


def _change(data_dir: Path) -> None:
    _write(data_dir / "vocabulary.yaml", {**BASE, "mine": {"prefLabel": "Mine"}})


@pytest.mark.parametrize(
    ("trouble", "reason"),
    [("junk index", "index file"), ("other owner", "dubious ownership"), ("no HEAD", "not a git repository")],
)
def test_a_failing_git_status_is_logged(
    git_data_dir: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, trouble: str, reason: str
):
    _change(git_data_dir)
    if trouble == "junk index":
        (git_data_dir / ".git" / "index").write_text("junk, and long enough to be read as an index")
    elif trouble == "other owner":
        monkeypatch.setenv("GIT_TEST_ASSUME_DIFFERENT_OWNER", "1")
        # GitHub's runners trust every directory (safe.directory = *).
        monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
        monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    else:
        (git_data_dir / ".git" / "HEAD").unlink()

    app_module._git_commit_data(git_data_dir, frozenset({"192.0.2.1"}))

    assert "auto-commit" in caplog.text
    assert reason in caplog.text
    assert app_module._pending_commit_ips == {"192.0.2.1"}


def test_a_failing_git_add_is_logged(git_data_dir: Path, caplog: pytest.LogCaptureFixture):
    _change(git_data_dir)
    (git_data_dir / ".git" / "index.lock").touch()

    app_module._git_commit_data(git_data_dir)

    assert "git add" in caplog.text
    assert "index.lock" in caplog.text


def test_a_data_dir_outside_git_is_left_alone_quietly(service_data_dir: Path, caplog: pytest.LogCaptureFixture):
    _write(service_data_dir / "vocabulary.yaml", BASE)

    app_module._git_commit_data(service_data_dir)

    assert not caplog.records


@pytest.mark.anyio
async def test_a_commit_after_a_timeout_logs_the_addresses_of_both(git_data_dir: Path, monkeypatch: pytest.MonkeyPatch):
    _change(git_data_dir)
    hook = git_data_dir / ".git" / "hooks" / "pre-commit"
    hook.parent.mkdir(exist_ok=True)
    hook.write_text("#!/bin/sh\nexec sleep 10\n")
    hook.chmod(0o755)
    monkeypatch.setattr(app_module, "_GIT_DEBOUNCE_SECONDS", 0)

    with monkeypatch.context() as patch:
        patch.setattr(app_module, "_GIT_TIMEOUT_SECONDS", 2)
        app_module._pending_commit_ips.add("192.0.2.1")
        await app_module._do_git_commit_after_delay()
    hook.unlink()
    app_module._pending_commit_ips.add("192.0.2.2")
    await app_module._do_git_commit_after_delay()

    log = (git_data_dir / ".git" / "tingbok-auto-commits.log").read_text().splitlines()
    assert [line.split()[-1] for line in log] == ["192.0.2.1,192.0.2.2"]
    assert not app_module._pending_commit_ips


def test_a_data_commit_takes_a_pending_base_along(git_data_dir: Path):
    """The startup commit may have timed out, with the merge and its base left uncommitted."""
    _change(git_data_dir)
    base_path_for(git_data_dir / "vocabulary.yaml").write_text("concepts: {}\n")

    app_module._git_commit_data(git_data_dir)

    committed = _git(git_data_dir, "show", "--name-only", "--format=", "HEAD").split()
    assert sorted(committed) == [".vocabulary.packaged.yaml", "vocabulary.yaml"]


def test_an_ignored_base_does_not_stop_a_data_commit(git_data_dir: Path):
    _change(git_data_dir)
    base_path_for(git_data_dir / "vocabulary.yaml").write_text("concepts: {}\n")
    (git_data_dir / ".git" / "info").mkdir(exist_ok=True)
    (git_data_dir / ".git" / "info" / "exclude").write_text(".*\n")

    app_module._git_commit_data(git_data_dir)

    assert _git(git_data_dir, "show", "--name-only", "--format=", "HEAD").split() == ["vocabulary.yaml"]


@pytest.mark.anyio
@pytest.mark.usefixtures("_no_background_tasks")
async def test_the_startup_merges_the_vocabulary_and_moves_the_lookups(service_data_dir: Path, skos_cache_dir: Path):
    """The two startup migrations, of the data dir and of the cache dir, in one start."""
    _write(service_data_dir / "vocabulary.yaml", {"local-only": {"prefLabel": "Mine"}})
    (skos_cache_dir / "concept_agrovoc_en_potatoes.json").write_text("{}")

    async with app_module.lifespan(app_module.app):
        assert {"local-only", "food"} <= app_module.vocabulary.keys()
        assert not (skos_cache_dir / "concept_agrovoc_en_potatoes.json").exists()
        assert (skos_cache_dir.with_name("lookup") / "concept_agrovoc_en_potatoes.json").exists()


def test_a_concept_deleted_from_data_and_base_is_taken_afresh(files):
    """The documented way to have an edited concept follow the package again."""
    packaged, data, base = files
    _write(base, {k: v for k, v in BASE.items() if k != "spanner"})
    _write(data, {k: v for k, v in BASE.items() if k != "spanner"})
    _write(packaged, {**BASE, "spanner": {"prefLabel": "Spanner", "broader": ["tools"]}})

    result = reconcile_vocabulary(packaged, data)

    assert _concepts(data)["spanner"] == {"prefLabel": "Spanner", "broader": ["tools"]}
    assert result.added == ["spanner"]


def test_a_comment_indented_into_a_concept_stays_with_it(files):
    packaged, data, base = files
    commented = SECTIONED.replace("    broader: [tools]\n", "    broader: [tools]\n    # not the hand tool\n")
    base.write_text(commented)
    data.write_text(commented)
    hammer = "  hammer:\n    prefLabel: Hammer\n"
    packaged.write_text(commented.replace("  # == Boat ==\n", hammer + "  # == Boat ==\n"))

    reconcile_vocabulary(packaged, data)

    assert data.read_text() == commented.replace("  # == Boat ==\n", hammer + "  # == Boat ==\n")
