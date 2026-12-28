import os
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

import tingbok.app as app_module
import tingbok.services.off as off_service_module
import tingbok.services.skos as skos_service_module
from tingbok.app import app


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def _no_git_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Drop the GIT_* variables git sets for its hooks.

    With the tests run from a pre-push hook, GIT_DIR would point every git
    command a test runs in its temporary directory at the real repository.
    """
    for name in [n for n in os.environ if n.startswith("GIT_")]:
        monkeypatch.delenv(name)


@pytest.fixture(autouse=True)
def _no_real_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the app's caches out of the user's own cache directory."""
    base = tmp_path / "app-cache"
    monkeypatch.setattr(app_module, "SKOS_CACHE_DIR", base / "skos")
    monkeypatch.setattr(app_module, "EAN_CACHE_DIR", base / "ean")
    monkeypatch.setattr(app_module, "WARNINGS_PATH", base / "lookup-warnings.json")


@pytest.fixture(autouse=True)
def _clear_skos_label_cache():
    """Clear the in-memory reverse label cache between tests to prevent cross-test pollution."""
    app_module._skos_label_cache.clear()
    yield
    app_module._skos_label_cache.clear()


@pytest.fixture(autouse=True)
def _no_real_off_taxonomy(monkeypatch: pytest.MonkeyPatch) -> None:
    """Never load the real Open Food Facts taxonomy in tests.

    With the ``off`` extra installed, ``get_taxonomy()`` reads (or downloads)
    the full taxonomy, and resolve/lookup results would depend on what OFF
    holds that day.  Tests that want OFF patch ``_get_taxonomy`` themselves.
    """
    monkeypatch.setattr(off_service_module, "_get_taxonomy", lambda *args, **kwargs: None)


@pytest.fixture(autouse=True)
def _load_vocabulary():
    """Ensure vocabulary is loaded for all tests.

    Also pre-marks all concepts as fetched so that existing tests using
    ``GET /api/vocabulary/{concept}`` don't trigger the on-demand label fetch.
    Tests that specifically test eager fetching should call
    ``app_module._concepts_fetched.discard(concept_id)`` in their setup.
    """
    if not app_module.vocabulary:
        app_module.vocabulary = app_module._load_vocabulary()
    app_module._vocab_uri_index = app_module._build_vocab_uri_index(app_module.vocabulary)
    app_module._concepts_fetched.update(app_module.vocabulary.keys())


@pytest.fixture
def skos_cache_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Provide a temporary SKOS cache directory, wired into the app."""
    cache_dir = tmp_path / "skos"
    cache_dir.mkdir()
    monkeypatch.setattr(app_module, "SKOS_CACHE_DIR", cache_dir)
    return cache_dir


@pytest.fixture
def _no_background_tasks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stub lifespan background tasks so tests never make real outbound HTTPS calls.

    The lifespan starts three long-running coroutines that call external APIs
    (Wikidata, DBpedia, AGROVOC cache refresh).  Cancelling them on shutdown
    does not stop already-running asyncio.to_thread() calls, leaving SSL sockets
    open.  Python's GC then raises ResourceWarning during the *next* test, which
    pytest (filterwarnings=error) converts into a failure.
    """

    async def _noop(*args: object, **kwargs: object) -> None:
        pass

    monkeypatch.setattr(app_module, "_discover_source_uris_background", _noop)
    monkeypatch.setattr(app_module, "_fetch_labels_background", _noop)
    monkeypatch.setattr(skos_service_module, "cache_refresh_loop", _noop)


@pytest.fixture
async def client(_no_background_tasks: None) -> AsyncClient:
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        yield ac
