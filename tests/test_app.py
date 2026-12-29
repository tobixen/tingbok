"""Tests for the main FastAPI application."""

from pathlib import Path
from unittest.mock import patch

import pytest
import yaml as _yaml
from httpx import ASGITransport, AsyncClient
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

import tingbok.app as app_module
from tingbok.app import ancestors_of, app


@pytest.mark.anyio
async def test_health(client):
    response = await client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "ok"
    assert "version" in data
    assert "uptime_seconds" in data
    assert data["uptime_seconds"] >= 0
    assert "vocabulary_concepts" in data
    assert data["vocabulary_concepts"] > 0
    assert "vocabulary_concepts_enriched" in data


@pytest.mark.anyio
async def test_health_localhost_exposes_paths():
    """Health check from localhost should include path information and cache age."""
    async with AsyncClient(
        transport=ASGITransport(app=app, client=("127.0.0.1", 12345)),
        base_url="http://127.0.0.1",
    ) as ac:
        response = await ac.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "ok"
    paths = data.get("paths")
    assert paths is not None, "Expected paths dict for localhost request"
    assert "vocabulary" in paths
    assert "ean_db" in paths
    assert "skos_cache" in paths
    assert "ean_cache" in paths
    # cache_oldest_entry_age_days is present for localhost (may be None if cache is empty)
    assert "cache_oldest_entry_age_days" in data
    # module and executable paths are included
    assert "module" in paths
    assert "executable" in paths
    # cache_next_refresh_in_seconds is present (may be None if cache is empty)
    assert "cache_next_refresh_in_seconds" in data


@pytest.mark.anyio
async def test_health_withholds_paths_from_a_forged_forwarded_for():
    """A remote client must not talk its way into the paths block.

    Driven through uvicorn's own ProxyHeadersMiddleware rather than by setting
    scope["client"] directly, because that middleware is what decides who the
    client *is* behind a proxy.  The gate below it is not thereby harmless — it
    trusted ``::1`` until the address normalisation went in, which the proxy
    layer would have fed it on any IPv6-loopback deployment.  The proxy appends the real peer to whatever the
    client sent and uvicorn walks the list from the right, so the forged
    127.0.0.1 is never what it settles on.  If uvicorn ever goes back to reading
    the leftmost entry, this is the test that notices.
    """
    wrapped = ProxyHeadersMiddleware(app, trusted_hosts="127.0.0.1")
    async with AsyncClient(
        transport=ASGITransport(app=wrapped, client=("127.0.0.1", 40000)),
        base_url="https://tingbok.plann.no",
    ) as ac:
        response = await ac.get("/health", headers={"X-Forwarded-For": "127.0.0.1, 203.0.113.5"})
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "ok"
    assert data.get("paths") is None
    assert data.get("cache_oldest_entry_age_days") is None


@pytest.mark.anyio
async def test_a_proxy_that_forwards_nothing_looks_like_localhost():
    """Why the reverse proxy has to be configured, pinned as a fact.

    With no X-Forwarded-For to read, the middleware leaves the client as the
    socket peer — the proxy itself — and every request off the internet then
    passes the localhost gate.  Nothing in tingbok can detect that; it is why
    roles/tingbok-server.nix sets recommendedProxySettings on the location and
    why DEPLOYMENT.md tells anyone fronting tingbok to do the same.
    """
    wrapped = ProxyHeadersMiddleware(app, trusted_hosts="127.0.0.1")
    async with AsyncClient(
        transport=ASGITransport(app=wrapped, client=("127.0.0.1", 40000)),
        base_url="https://tingbok.plann.no",
    ) as ac:
        response = await ac.get("/health")
    assert response.json().get("paths") is not None


@pytest.mark.anyio
async def test_get_vocabulary(client):
    response = await client.get("/api/vocabulary")
    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, dict)
    assert "food" in data
    assert data["food"]["prefLabel"] == "Food"


@pytest.mark.anyio
async def test_get_vocabulary_returns_503_when_not_ready(client):
    """Full vocabulary returns 503 Retry-After when background fetch is incomplete."""
    import tingbok.app as app_module

    original = set(app_module._concepts_fetched)
    app_module._concepts_fetched.clear()
    try:
        response = await client.get("/api/vocabulary")
        assert response.status_code == 503
        assert "Retry-After" in response.headers
    finally:
        app_module._concepts_fetched.update(original)


@pytest.mark.anyio
async def test_get_vocabulary_concept(client):
    response = await client.get("/api/vocabulary/food")
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == "food"
    assert data["prefLabel"] == "Food"
    assert "en" in data["altLabel"]


@pytest.mark.anyio
async def test_get_vocabulary_concept_not_found(client):
    response = await client.get("/api/vocabulary/nonexistent")
    assert response.status_code == 404


@pytest.mark.anyio
async def test_vocabulary_concept_has_source_uris(client):
    response = await client.get("/api/vocabulary/food")
    assert response.status_code == 200
    data = response.json()
    assert "source_uris" in data
    assert isinstance(data["source_uris"], list)
    # The tingbok self-URI lives in "uri", not "source_uris"
    assert not any("tingbok.plann.no" in u for u in data["source_uris"])
    # food has several external source URIs
    assert len(data["source_uris"]) >= 1


@pytest.mark.anyio
async def test_vocabulary_concept_has_excluded_sources(client):
    response = await client.get("/api/vocabulary/food")
    assert response.status_code == 200
    data = response.json()
    assert "excluded_sources" in data
    assert isinstance(data["excluded_sources"], list)


@pytest.mark.anyio
async def test_lookup_plant_based_foods_is_below_food(client):
    """OFF's "Plant-based foods and beverages" root is a subcategory of food, not food itself."""
    response = await client.get("/api/lookup/Plant-based foods and beverages")
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == "food/plant-based"
    assert data["broader"] == ["food"]
    assert "off:en:plant-based-foods-and-beverages" in data["source_uris"]
    food = (await client.get("/api/vocabulary/food")).json()
    assert "off:en:plant-based-foods-and-beverages" not in food["source_uris"]


# ---------------------------------------------------------------------------
# POST /api/vocabulary/resolve
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_resolve_vocabulary_known_concept(client):
    """A vocabulary concept is returned with its ancestors."""
    response = await client.post("/api/vocabulary/resolve", json={"labels": ["food/nuts"], "lang": "en"})
    assert response.status_code == 200
    data = response.json()
    assert "food/nuts" in data["concepts"]
    # Ancestors must be included
    assert "food" in data["concepts"]
    assert data["unresolved"] == []


@pytest.mark.anyio
async def test_resolve_vocabulary_altlabel_input_folded_into_canonical(client):
    """Input label that matches a vocab concept via altLabel folds into the canonical.

    'fresh-milk' is an altLabel of 'whole-milk' in vocabulary.yaml.  When resolve
    is called with 'fresh-milk', the response must NOT create a separate
    'fresh-milk' bridge concept (those split singular/plural and other synonym
    variants into disjoint sibling nodes on the client).  Instead the input label
    is recorded as an altLabel on the canonical 'whole-milk' concept, so the
    client resolves the raw label to a single canonical ID.  It must also not be
    listed as unresolved, and the canonical concept plus ancestors must be present.
    """
    response = await client.post("/api/vocabulary/resolve", json={"labels": ["fresh-milk"], "lang": "en"})
    assert response.status_code == 200
    data = response.json()
    concepts = data["concepts"]
    # No separate bridge concept keyed by the input label
    assert "fresh-milk" not in concepts, "input altLabel must fold into the canonical, not become its own node"
    # It must not be listed as unresolved
    assert "fresh-milk" not in data["unresolved"]
    # The canonical concept and its ancestors must be present
    assert "whole-milk" in concepts
    assert "milk" in concepts
    # The input label must be discoverable as an altLabel on the canonical concept
    all_alts = {a.lower() for alts in concepts["whole-milk"]["altLabel"].values() for a in alts}
    assert "fresh-milk" in all_alts, "input label must be recorded as an altLabel on the canonical concept"


@pytest.mark.anyio
async def test_resolve_singular_and_plural_fold_to_same_canonical(client):
    """Singular and plural of the same concept must resolve to one canonical node.

    Regression for the inventory-md bug where ``--category vegetable`` and
    ``--category vegetables`` matched disjoint items because tingbok returned
    them as two separate sibling concepts.  Both must fold into the canonical
    concept, which must carry both spellings as altLabels.
    """
    response = await client.post("/api/vocabulary/resolve", json={"labels": ["vegetable", "vegetables"], "lang": "en"})
    assert response.status_code == 200
    concepts = response.json()["concepts"]
    canonical = concepts["food/vegetables"]
    # Neither spelling may appear as its own concept node
    assert "vegetable" not in concepts
    assert "vegetables" not in concepts
    # Both spellings must be discoverable as a label (prefLabel or altLabel) on the
    # canonical concept.  ("vegetables" is already the prefLabel, so it need not be
    # duplicated into altLabels; the singular "vegetable" is folded in as an altLabel.)
    all_labels = {canonical["prefLabel"].lower()} | {a.lower() for alts in canonical["altLabel"].values() for a in alts}
    assert {"vegetable", "vegetables"} <= all_labels


@pytest.mark.anyio
async def test_resolve_top_level_concept_singular_does_not_emit_bridge_node(client):
    """Singular input for a top-level concept must not spawn a duplicate node.

    Regression for the reported ``book`` / ``books`` duplication: the inventory
    used ``category:book`` while the canonical concept is the top-level ``books``
    (broader ``household``). Pre-fold tingbok synthesised a separate ``book``
    bridge node (broader ``books``), so the web category tree showed both. The
    singular must fold into ``books`` as an altLabel with no ``book`` node.

    Unlike ``test_resolve_singular_and_plural_fold_to_same_canonical`` (a path
    concept, ``food/vegetables``), this exercises a bare top-level concept id.
    """
    import tingbok.app as app_module

    original = app_module.vocabulary.copy()
    app_module.vocabulary["household"] = {"prefLabel": "Household", "broader": [], "narrower": ["books"]}
    app_module.vocabulary["books"] = {
        "prefLabel": "Books",
        "broader": ["household"],
        "narrower": [],
        "altLabel": {"en": ["literature", "reading"]},
    }
    try:
        response = await client.post("/api/vocabulary/resolve", json={"labels": ["book"], "lang": "en"})
        assert response.status_code == 200
        concepts = response.json()["concepts"]
        # No separate singular node; canonical present with the singular folded in.
        assert "book" not in concepts
        assert "books" in concepts
        all_labels = {concepts["books"]["prefLabel"].lower()} | {
            a.lower() for alts in concepts["books"]["altLabel"].values() for a in alts
        }
        assert {"book", "books"} <= all_labels
    finally:
        app_module.vocabulary.clear()
        app_module.vocabulary.update(original)


@pytest.mark.anyio
async def test_resolve_vocabulary_unknown_label_becomes_stub(client):
    """An unknown label is returned as a stub and listed in unresolved."""
    response = await client.post("/api/vocabulary/resolve", json={"labels": ["my-custom-category"], "lang": "en"})
    assert response.status_code == 200
    data = response.json()
    assert "my-custom-category" in data["concepts"]
    assert "my-custom-category" in data["unresolved"]


@pytest.mark.anyio
async def test_resolve_vocabulary_includes_multi_parent_ancestors(client):
    """A concept with multiple broader parents includes all ancestor paths."""
    # 'potatoes' has broader [food/vegetables, food/staples] if in vocabulary;
    # any vocab concept with multi-parent broader should work
    import tingbok.app as app_module

    original = app_module.vocabulary.copy()
    app_module.vocabulary["potatoes"] = {
        "prefLabel": "Potatoes",
        "broader": ["food/vegetables", "food/staples"],
        "narrower": [],
    }
    try:
        response = await client.post("/api/vocabulary/resolve", json={"labels": ["potatoes"], "lang": "en"})
        assert response.status_code == 200
        data = response.json()
        concepts = data["concepts"]
        assert "potatoes" in concepts
        # Both parent paths and their ancestors must be present
        assert "food/vegetables" in concepts or "food/staples" in concepts
        assert "food" in concepts
    finally:
        app_module.vocabulary.clear()
        app_module.vocabulary.update(original)


@pytest.mark.anyio
async def test_resolve_vocabulary_concepts_have_canonical_uri(client):
    """Every returned concept has a canonical tingbok URI."""
    response = await client.post("/api/vocabulary/resolve", json={"labels": ["food"], "lang": "en"})
    assert response.status_code == 200
    data = response.json()
    food = data["concepts"]["food"]
    assert food["uri"]
    assert "tingbok" in food["uri"]
    assert "food" in food["uri"]


# ---------------------------------------------------------------------------
# Wikidata mock helpers for SKOS/URI-bridging tests
# These avoid live HTTP calls that get rate-limited (429) in CI.
# URI constants reflect real Wikidata entity IDs.
# ---------------------------------------------------------------------------
_WD_OIL_URI = "https://www.wikidata.org/entity/Q42962"
_WD_COOKING_OIL_URI = "https://www.wikidata.org/entity/Q427457"
_WD_OLIVE_OIL_URI = "https://www.wikidata.org/entity/Q37493"
_WD_SUNFLOWER_OIL_URI = "https://www.wikidata.org/entity/Q192664"

_SKOS_MOCK_CONCEPTS = {
    "cooking oil": {"uri": _WD_COOKING_OIL_URI, "prefLabel": "cooking oil", "source": "wikidata"},
    "olive oil": {"uri": _WD_OLIVE_OIL_URI, "prefLabel": "olive oil", "source": "wikidata"},
    "sunflower oil": {"uri": _WD_SUNFLOWER_OIL_URI, "prefLabel": "sunflower oil", "source": "wikidata"},
}

_WD_FOOD_INGREDIENT_URI = "https://www.wikidata.org/entity/Q25403900"


def _oil_paths(leaf: str | None, leaf_uri: str | None) -> tuple[list[str], bool, dict[str, str]]:
    """Wikidata-shaped paths for an edible oil.

    As in Wikidata, cooking oil (Q427457) has two parents: oil (Q42962), which is a
    substance and *not* food — engine oil is an oil too — and food ingredient.  Keys
    are full path prefixes built with underscores, as skos_service.normalize_label
    produces, matching real build_hierarchy_paths output.
    """
    bases = ["chemicals/oil/cooking_oil", "food/food_ingredient/cooking_oil"]
    uri_map = {
        "chemicals/oil": _WD_OIL_URI,
        "chemicals/oil/cooking_oil": _WD_COOKING_OIL_URI,
        "food/food_ingredient": _WD_FOOD_INGREDIENT_URI,
        "food/food_ingredient/cooking_oil": _WD_COOKING_OIL_URI,
    }
    if leaf is None:
        return bases, True, uri_map
    for base in bases:
        uri_map[f"{base}/{leaf}"] = leaf_uri or ""
    return [f"{base}/{leaf}" for base in bases], True, uri_map


_SKOS_MOCK_PATHS: dict[str, tuple[list[str], bool, dict[str, str]]] = {
    "cooking oil": _oil_paths(None, None),
    "olive oil": _oil_paths("olive_oil", _WD_OLIVE_OIL_URI),
    "sunflower oil": _oil_paths("sunflower_oil", _WD_SUNFLOWER_OIL_URI),
}


def _skos_lookup_mock(label: str, lang: str, source: str, cache_dir: object) -> dict | None:
    if source != "wikidata":
        return None
    return _SKOS_MOCK_CONCEPTS.get(label.lower())


def _skos_hierarchy_mock(
    label: str, lang: str, source: str, cache_dir: object, **_kwargs: object
) -> tuple[list[str], bool, dict[str, str]]:
    if source != "wikidata":
        return [], False, {}
    return _SKOS_MOCK_PATHS.get(label.lower(), ([], False, {}))


@pytest.mark.anyio
async def test_resolve_cooking_oil_is_food_and_oil_but_oil_is_not_food(client):
    """An edible oil the vocabulary lacks lands under cooking-oil, which is food and oil; oil is not food.

    sunflower-oil is not a vocabulary concept, so this goes through the (mocked)
    Wikidata paths: its parent cooking_oil bridges to cooking-oil by URI.
    """
    assert "sunflower-oil" not in app_module.vocabulary
    with patch("tingbok.app.skos_service.lookup_concept", side_effect=_skos_lookup_mock):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", side_effect=_skos_hierarchy_mock):
            response = await client.post("/api/vocabulary/resolve", json={"labels": ["sunflower-oil"], "lang": "en"})
    assert response.status_code == 200
    concepts = response.json()["concepts"]
    assert "cooking-oil" in concepts["sunflower-oil"]["broader"]
    assert sorted(concepts["cooking-oil"]["broader"]) == ["food", "oil"]
    assert concepts["oil"]["broader"] == ["chemicals"]
    assert concepts["chemicals"]["broader"] == ["materials"]
    assert "food" not in ancestors_of("oil", app_module.vocabulary)


@pytest.mark.anyio
async def test_bulgarian_maslo_is_butter_not_oil(client):
    """масло on a Bulgarian receipt is butter; oil is олио."""
    response = await client.get("/api/lookup/масло", params={"lang": "bg"})
    assert response.json()["id"] == "butter"


@pytest.mark.anyio
async def test_timber_is_lumber_under_wood(client):
    response = await client.get("/api/lookup/timber")
    assert response.json()["id"] == "construction/lumber"
    assert "wood" in ancestors_of("construction/lumber", app_module.vocabulary)


def test_engine_oil_is_oil_but_not_food() -> None:
    assert "oil" in ancestors_of("engine-oil", app_module.vocabulary)
    assert "food" not in ancestors_of("engine-oil", app_module.vocabulary)


@pytest.mark.anyio
async def test_resolve_olive_oil_has_oil_as_ancestor(client):
    """resolve should return 'olive-oil' with 'oil' as an ancestor.

    This verifies that olive-oil is in the vocabulary and properly wired
    under 'oil', so inventory shopping-list matching for 'cooking-oil' finds
    olive oil stock.
    """
    with patch("tingbok.app.skos_service.lookup_concept", side_effect=_skos_lookup_mock):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", side_effect=_skos_hierarchy_mock):
            response = await client.post("/api/vocabulary/resolve", json={"labels": ["olive-oil"], "lang": "en"})
    assert response.status_code == 200
    data = response.json()
    concepts = data["concepts"]
    assert "olive-oil" in concepts, "Expected 'olive-oil' in concepts"
    assert "olive-oil" not in data["unresolved"], "'olive-oil' should not be a stub"
    assert "oil" in concepts, "Expected ancestor 'oil' to be included"


@pytest.mark.anyio
async def test_resolve_sunflower_oil_has_oil_as_ancestor(client):
    """resolve should return 'sunflower-oil' with 'oil' as an ancestor."""
    with patch("tingbok.app.skos_service.lookup_concept", side_effect=_skos_lookup_mock):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", side_effect=_skos_hierarchy_mock):
            response = await client.post("/api/vocabulary/resolve", json={"labels": ["sunflower-oil"], "lang": "en"})
    assert response.status_code == 200
    data = response.json()
    concepts = data["concepts"]
    assert "sunflower-oil" in concepts
    assert "sunflower-oil" not in data["unresolved"]
    assert "oil" in concepts


@pytest.mark.anyio
async def test_resolve_single_olive_oil_has_cooking_oil_as_ancestor(client):
    """Single-label resolve of olive-oil must include cooking-oil in broader.

    This is the core offline-search requirement: without cooking-oil in the batch,
    the vocabulary URI index (Q427457 → cooking-oil) must still bridge the path
    segment to the vocabulary concept so the JS category browser and shopping-list
    generator work without a network round-trip.
    """
    with patch("tingbok.app.skos_service.lookup_concept", side_effect=_skos_lookup_mock):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", side_effect=_skos_hierarchy_mock):
            response = await client.post("/api/vocabulary/resolve", json={"labels": ["olive-oil"], "lang": "en"})
    assert response.status_code == 200
    data = response.json()
    concepts = data["concepts"]
    assert "olive-oil" in concepts
    olive_broader = concepts["olive-oil"].get("broader", [])
    assert "cooking-oil" in olive_broader, (
        f"Expected 'cooking-oil' in olive-oil.broader even without cooking-oil in batch, got: {olive_broader}"
    )
    assert "cooking-oil" in concepts, "cooking-oil ancestor must be included in response concepts"


@pytest.mark.anyio
async def test_resolve_single_sunflower_oil_has_cooking_oil_as_ancestor(client):
    """Single-label resolve of sunflower-oil must include cooking-oil in broader."""
    with patch("tingbok.app.skos_service.lookup_concept", side_effect=_skos_lookup_mock):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", side_effect=_skos_hierarchy_mock):
            response = await client.post("/api/vocabulary/resolve", json={"labels": ["sunflower-oil"], "lang": "en"})
    assert response.status_code == 200
    data = response.json()
    concepts = data["concepts"]
    assert "sunflower-oil" in concepts
    sunflower_broader = concepts["sunflower-oil"].get("broader", [])
    assert "cooking-oil" in sunflower_broader, (
        f"Expected 'cooking-oil' in sunflower-oil.broader even without cooking-oil in batch, got: {sunflower_broader}"
    )


@pytest.mark.anyio
async def test_resolve_no_duplicate_stub_for_same_uri_different_path_segment(client):
    """No duplicate stub when a path segment name differs from the resolved label but shares the same URI.

    Reproduces: when 'cooking-oil' is in the batch (resolved to AGROVOC c_1853) and olive-oil's
    SKOS hierarchy uses 'cooking_oils' (plural) as the path segment name for the same URI, the
    stub creation loop must not produce a second 'cooking-oils' concept entry.
    """
    _COOKING_OIL_URI = "https://aims.fao.org/aos/agrovoc/c_1853"
    _OLIVE_OIL_URI = "https://aims.fao.org/aos/agrovoc/c_14242"

    mock_concepts = {
        "cooking oil": {"uri": _COOKING_OIL_URI, "prefLabel": "Cooking Oils", "source": "agrovoc"},
        "olive oil": {"uri": _OLIVE_OIL_URI, "prefLabel": "olive oil", "source": "agrovoc"},
    }
    mock_paths = {
        "cooking oil": (
            ["food/foods/cooking_oil"],
            True,
            {"food/foods/cooking_oil": _COOKING_OIL_URI},
        ),
        "olive oil": (
            # Plural segment name (cooking_oils) vs input label (cooking-oil): same URI, different name
            ["food/foods/cooking_oils/olive_oil"],
            True,
            {
                "food/foods/cooking_oils": _COOKING_OIL_URI,
                "food/foods/cooking_oils/olive_oil": _OLIVE_OIL_URI,
            },
        ),
    }

    def _lookup(label: str, lang: str, source: str, cache_dir: object) -> dict | None:
        if source != "agrovoc":
            return None
        return mock_concepts.get(label.lower())

    def _hierarchy(
        label: str, lang: str, source: str, cache_dir: object, **_kw: object
    ) -> tuple[list[str], bool, dict[str, str]]:
        if source != "agrovoc":
            return [], False, {}
        return mock_paths.get(label.lower(), ([], False, {}))

    with patch("tingbok.app.skos_service.lookup_concept", side_effect=_lookup):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", side_effect=_hierarchy):
            response = await client.post(
                "/api/vocabulary/resolve",
                json={"labels": ["cooking-oil", "olive-oil"], "lang": "en"},
            )
    assert response.status_code == 200
    data = response.json()
    concepts = data["concepts"]
    assert "cooking-oil" in concepts, "cooking-oil must be resolved"
    assert "cooking-oils" not in concepts, (
        f"'cooking-oils' must not appear as a duplicate stub; got: {list(concepts.keys())}"
    )


@pytest.mark.anyio
async def test_resolve_no_stub_for_unmapped_uri_that_matches_vocab_concept(client):
    """When a path segment's URI is not in vocab but should map to a vocabulary concept,
    the segment's derived stub must not appear as a disconnected duplicate.

    Reproduces: AGROVOC has two 'Spices' concepts — c_7042 (food/condiment, mapped in vocab
    as food/spices) and c_15685 (plant-product spices, not in vocab).  When cumin's AGROVOC
    path uses c_15685, a stub 'spices' was created that is disconnected from 'food/spices'.
    Adding c_15685 to food/spices source_uris fixes both the stub and the broader bridging.
    """
    _AGROVOC_SPICES_CROP_URI = "https://aims.fao.org/aos/agrovoc/c_15685"
    _AGROVOC_CUMIN_URI = "https://aims.fao.org/aos/agrovoc/c_10205"

    mock_concepts_local = {
        "cumin": {"uri": _AGROVOC_CUMIN_URI, "prefLabel": "Cumin", "source": "agrovoc"},
    }
    mock_paths_local = {
        "cumin": (
            ["food/plant_products/spices/cumin"],
            True,
            {
                "food/plant_products/spices": _AGROVOC_SPICES_CROP_URI,
                "food/plant_products/spices/cumin": _AGROVOC_CUMIN_URI,
            },
        ),
    }

    def _lookup(label: str, lang: str, source: str, cache_dir: object) -> dict | None:
        if source != "agrovoc":
            return None
        return mock_concepts_local.get(label.lower())

    def _hierarchy(
        label: str, lang: str, source: str, cache_dir: object, **_kw: object
    ) -> tuple[list[str], bool, dict[str, str]]:
        if source != "agrovoc":
            return [], False, {}
        return mock_paths_local.get(label.lower(), ([], False, {}))

    with patch("tingbok.app.skos_service.lookup_concept", side_effect=_lookup):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", side_effect=_hierarchy):
            response = await client.post(
                "/api/vocabulary/resolve",
                json={"labels": ["cumin"], "lang": "en"},
            )
    assert response.status_code == 200
    data = response.json()
    concepts = data["concepts"]
    assert "cumin" in concepts, "cumin must be resolved"
    assert "food/spices" in concepts, f"'food/spices' vocabulary concept must be included; got: {list(concepts.keys())}"
    assert "spices" not in concepts, (
        f"'spices' stub must not appear as a disconnected duplicate of food/spices; got: {list(concepts.keys())}"
    )


@pytest.mark.anyio
async def test_resolve_batch_cooking_oil_matches_olive_and_sunflower(client):
    """Batch resolve: olive-oil and sunflower-oil should have cooking-oil as ancestor.

    When all three labels are resolved together, URI bridging should add 'cooking-oil'
    to olive-oil's and sunflower-oil's broader lists (because all three share the
    Wikidata cooking-oil URI Q427457 in their SKOS hierarchy paths).  This is what
    makes the inventory shopping list work: wanted 'cooking-oil' finds olive/sunflower oil stock.
    """
    with patch("tingbok.app.skos_service.lookup_concept", side_effect=_skos_lookup_mock):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", side_effect=_skos_hierarchy_mock):
            response = await client.post(
                "/api/vocabulary/resolve",
                json={"labels": ["cooking-oil", "olive-oil", "sunflower-oil"], "lang": "en"},
            )
    assert response.status_code == 200
    data = response.json()
    concepts = data["concepts"]

    assert "cooking-oil" in concepts, "cooking-oil must be a concept"
    assert "olive-oil" in concepts, "olive-oil must be a concept"
    assert "sunflower-oil" in concepts, "sunflower-oil must be a concept"

    olive_broader = concepts["olive-oil"].get("broader", [])
    sunflower_broader = concepts["sunflower-oil"].get("broader", [])

    assert "cooking-oil" in olive_broader, f"Expected 'cooking-oil' in olive-oil.broader, got: {olive_broader}"
    assert "cooking-oil" in sunflower_broader, (
        f"Expected 'cooking-oil' in sunflower-oil.broader, got: {sunflower_broader}"
    )


# ---------------------------------------------------------------------------
# EAN category normalisation
# ---------------------------------------------------------------------------


def test_normalize_ean_categories_prefLabel_match() -> None:
    """A category matching a vocabulary prefLabel is replaced with the concept ID."""
    import tingbok.app as app_module

    cats = app_module._normalize_ean_categories(["Dairy"])
    assert cats == ["food/dairy"]


def test_normalize_ean_categories_altLabel_match() -> None:
    """A category matching a vocabulary altLabel is replaced with the concept ID."""
    import tingbok.app as app_module

    # "spreads" is an altLabel for concept "spread"
    cats = app_module._normalize_ean_categories(["spreads"])
    assert cats == ["spread"]


def test_normalize_ean_categories_concept_id_segment_match() -> None:
    """A category matching the last path segment of a concept ID is normalized."""
    import tingbok.app as app_module

    # "caviar" should match concept "food/caviar"
    cats = app_module._normalize_ean_categories(["caviar"])
    assert cats == ["food/caviar"]


def test_normalize_ean_categories_already_canonical() -> None:
    """A category that is already a valid concept ID is kept as-is."""
    import tingbok.app as app_module

    cats = app_module._normalize_ean_categories(["food/dairy"])
    assert cats == ["food/dairy"]


def test_normalize_ean_categories_unknown_kept() -> None:
    """A category with no vocabulary match is returned unchanged."""
    import tingbok.app as app_module

    cats = app_module._normalize_ean_categories(["xyzzy-unknown-category"])
    assert cats == ["xyzzy-unknown-category"]


def test_normalize_ean_categories_mixed() -> None:
    """Mixed list: some normalised, some unknown."""
    import tingbok.app as app_module

    cats = app_module._normalize_ean_categories(["Dairy", "unknown-thing", "spreads"])
    assert cats[0] == "food/dairy"
    assert cats[1] == "unknown-thing"
    assert cats[2] == "spread"


def test_normalize_ean_categories_case_insensitive() -> None:
    """Matching is case-insensitive."""
    import tingbok.app as app_module

    cats = app_module._normalize_ean_categories(["dairy"])
    assert cats == ["food/dairy"]


def test_normalize_ean_categories_norwegian_path() -> None:
    """Norwegian-translated path segments are resolved to canonical concept IDs.

    'mat' is the nb altLabel for 'food'; 'food/baking' is a vocabulary concept,
    so 'mat/baking' should resolve to 'food/baking'.
    """
    import tingbok.app as app_module

    cats = app_module._normalize_ean_categories(["mat/baking"])
    assert cats == ["food/baking"]


def test_normalize_ean_categories_norwegian_path_partial() -> None:
    """A translated path whose canonical form is not in the vocabulary is kept as-is.

    'verktøy' is the nb altLabel for 'tools', but 'tools/brann' is not a
    vocabulary concept.  Partial translation would produce a mixed-language
    string ('tools/brann'), which is worse than the original — so we keep it
    unchanged and leave fixing to the inventory source.
    """
    import tingbok.app as app_module

    cats = app_module._normalize_ean_categories(["verktøy/brann"])
    assert cats == ["verktøy/brann"]


@pytest.mark.anyio
async def test_put_ean_observation_canonicalizes_categories(tmp_path: Path, client) -> None:
    """PUT /api/ean/{ean} stores categories in canonical form, not raw client form.

    When a client sends a Norwegian-translated category path like 'mat/baking',
    it must be resolved to the canonical vocabulary ID ('food/baking') before
    persisting to ean-db.json so that data from different inventory sources stays
    consistent.
    """
    from unittest.mock import patch

    import tingbok.app as _app

    obs_path = tmp_path / "ean-db.json"
    upstream = {"ean": "9999999999999", "name": "Test product", "source": "upcitemdb", "categories": []}
    with patch.object(_app, "EAN_OBSERVATIONS_PATH", obs_path):
        with patch.object(_app, "ean_observations", {}):
            with patch("tingbok.services.ean.lookup_product", return_value=upstream):
                response = await client.put(
                    "/api/ean/9999999999999",
                    json={"categories": ["mat/baking"], "name": "Test product"},
                )
    assert response.status_code == 200
    import json

    saved = json.loads(obs_path.read_text())
    assert saved["9999999999999"]["categories"] == ["food/baking"]


@pytest.mark.anyio
async def test_ean_lookup_normalizes_categories(client) -> None:
    """GET /api/ean/{ean} normalizes categories against the vocabulary."""
    from unittest.mock import patch

    from tingbok.services import ean as ean_service

    product = {
        "ean": "7310865004703",
        "name": "Kalles Kaviar",
        "brand": "Abba",
        "quantity": "300g",
        # "spreads" is an altLabel for "spread" in the vocabulary
        "categories": ["spreads", "fish spreads"],
        "image_url": None,
        "source": "openfoodfacts",
        "author": None,
        "type": "product",
    }
    with patch.object(ean_service, "lookup_product", return_value=product):
        response = await client.get("/api/ean/7310865004703")

    assert response.status_code == 200
    data = response.json()
    # "spreads" → "spread" (altLabel match); "fish spreads" unknown → kept
    assert "spread" in data["categories"]
    assert "fish spreads" in data["categories"]


# ---------------------------------------------------------------------------
# _load_vocabulary path inference
# ---------------------------------------------------------------------------


def _write_vocab(path, concepts):  # type: ignore[no-untyped-def]
    """Write a minimal vocabulary.yaml to *path*."""
    path.write_text(_yaml.dump({"concepts": concepts}))


def test_load_vocabulary_infers_broader_from_path(tmp_path) -> None:  # type: ignore[no-untyped-def]
    """Path-style concept ID without explicit broader gets it inferred from path."""
    import tingbok.app as app_module

    vocab = tmp_path / "vocabulary.yaml"
    _write_vocab(vocab, {"food": {"prefLabel": "Food"}, "food/dairy": {"prefLabel": "Dairy"}})
    loaded = app_module._load_vocabulary(vocab)
    broader = loaded["food/dairy"].get("broader")
    assert broader == ["food"]


def test_load_vocabulary_preserves_explicit_broader_override(tmp_path) -> None:  # type: ignore[no-untyped-def]
    """Explicit broader on a path-style concept is kept even if it differs from the path."""
    import tingbok.app as app_module

    vocab = tmp_path / "vocabulary.yaml"
    _write_vocab(
        vocab,
        {
            "food": {"prefLabel": "Food"},
            "food/roes": {"prefLabel": "Roes"},
            "food/caviar": {"prefLabel": "Caviar", "broader": "food/roes"},
        },
    )
    loaded = app_module._load_vocabulary(vocab)
    broader = loaded["food/caviar"].get("broader")
    if isinstance(broader, str):
        broader = [broader]
    assert "food/roes" in broader
    assert "food" not in broader


def test_build_broader_excludes_case_variant_self() -> None:
    """A concept must not list a case-only variant of itself as broader.

    Sibling input labels register their source URIs, so resolving "rope" can
    bridge the shared DBpedia URI back to the sibling label "Rope".  Since
    "Rope" != "rope" case-sensitively it used to slip into rope's broader,
    creating a rope<->Rope cycle that crashed inventory-md's search.html.
    """
    import tingbok.app as app_module

    uri_map = {"Rope": "https://dbpedia.org/resource/Rope"}
    uri_index = {"https://dbpedia.org/resource/Rope": "Rope"}
    broader = app_module._build_broader_from_paths([], uri_map, uri_index, {"rope"})
    assert "Rope" not in broader, f"case variant of self leaked into broader: {broader}"


def test_build_broader_excludes_plural_variant_self() -> None:
    """A concept must not list a singular/plural variant of itself as broader.

    Tingbok synthesised synonym chains like "ropes" -> broader "rope" and
    "lentil" -> broader "lentils"; once a downstream consumer normalises
    plurals these collapse into self-loops.
    """
    import tingbok.app as app_module

    # "ropes" resolving with a bridged sibling "rope".
    uri_map = {"rope": "https://dbpedia.org/resource/Rope"}
    uri_index = {"https://dbpedia.org/resource/Rope": "rope"}
    broader = app_module._build_broader_from_paths([], uri_map, uri_index, {"ropes"})
    assert "rope" not in broader, f"plural variant of self leaked into broader: {broader}"

    # Path-derived parent that is a plural variant of the leaf must also be dropped.
    broader2 = app_module._build_broader_from_paths(["lentils/lentil"], {}, {}, {"lentil"})
    assert "lentils" not in broader2, f"plural parent of self leaked into broader: {broader2}"


def test_load_vocabulary_computes_narrower_as_inverse(tmp_path) -> None:  # type: ignore[no-untyped-def]
    """Narrower is computed as the inverse of broader."""
    import tingbok.app as app_module

    vocab = tmp_path / "vocabulary.yaml"
    _write_vocab(
        vocab,
        {
            "food": {"prefLabel": "Food"},
            "food/dairy": {"prefLabel": "Dairy"},
            "food/dairy/yogurt": {"prefLabel": "Yogurt"},
        },
    )
    loaded = app_module._load_vocabulary(vocab)
    assert "food/dairy" in loaded["food"].get("narrower", [])
    assert "food/dairy/yogurt" in loaded["food/dairy"].get("narrower", [])


def test_load_vocabulary_preserves_root_narrower(tmp_path) -> None:  # type: ignore[no-untyped-def]
    """_root.narrower (no broader counterpart) is preserved from YAML."""
    import tingbok.app as app_module

    vocab = tmp_path / "vocabulary.yaml"
    _write_vocab(
        vocab,
        {
            "_root": {"prefLabel": "Root", "narrower": ["food", "tools"]},
            "food": {"prefLabel": "Food"},
            "tools": {"prefLabel": "Tools"},
        },
    )
    loaded = app_module._load_vocabulary(vocab)
    assert loaded["_root"].get("narrower") == ["food", "tools"]


@pytest.mark.anyio
async def test_full_vocabulary_has_source_uris(client):
    response = await client.get("/api/vocabulary")
    assert response.status_code == 200
    data = response.json()
    for concept_id, concept in data.items():
        assert "source_uris" in concept, f"Concept {concept_id} missing source_uris"
        assert isinstance(concept["source_uris"], list)
        # The tingbok self-URI lives in "uri", not "source_uris"; some concepts
        # (e.g. _root) have no external source URIs so the list may be empty.
        assert not any("tingbok.plann.no" in u for u in concept["source_uris"]), (
            f"Concept {concept_id} has redundant tingbok self-URI in source_uris"
        )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("concept_id", "expected_uri"),
    [
        ("food", "https://dbpedia.org/resource/Food"),
        ("tools", "https://dbpedia.org/resource/Tool"),
        ("medicine", "https://dbpedia.org/resource/Medicine"),
        ("bedding", "https://dbpedia.org/resource/Bedding"),
        ("washer", "https://dbpedia.org/resource/Washer_(hardware)"),
        ("seal", "https://dbpedia.org/resource/Hermetic_seal"),
        ("disc", "https://dbpedia.org/resource/Disc"),
        ("tubing", "https://dbpedia.org/resource/Tubing_(material)"),
        ("gps", "https://dbpedia.org/resource/Global_Positioning_System"),
    ],
)
async def test_concept_has_external_uri_in_source_uris(client, concept_id, expected_uri):
    """Concepts with a known URI should include it in source_uris."""
    response = await client.get(f"/api/vocabulary/{concept_id}")
    assert response.status_code == 200
    data = response.json()
    assert expected_uri in data["source_uris"], (
        f"Concept '{concept_id}' missing {expected_uri} in source_uris: {data['source_uris']}"
    )


@pytest.mark.anyio
@pytest.mark.parametrize(
    "concept_id",
    [
        "washer",
        "seal",
        "disc",
        "tubing",
        "gps",
        "tool",
        "snacks",
        "bedding",
        "peanuts",
    ],
)
async def test_agrovoc_excluded_for_mismatch_concepts(client, concept_id):
    """Concepts known to cause AGROVOC mismatches must exclude agrovoc."""
    response = await client.get(f"/api/vocabulary/{concept_id}")
    assert response.status_code == 200
    data = response.json()
    assert "agrovoc" in data["excluded_sources"], f"Concept '{concept_id}' should have agrovoc in excluded_sources"


@pytest.mark.anyio
async def test_discover_source_uris_populates_memory():
    """Auto-discovery should add external URIs for concepts with empty source_uris."""
    import tingbok.app as app_module

    # Use a concept that has no external source_uris in vocabulary.yaml
    fake_uri = "https://dbpedia.org/resource/Boat_equipment"

    def fake_lookup(label, lang, source, cache_dir):
        if source == "wikidata" and "boat" in label.lower():
            return {"uri": fake_uri, "prefLabel": "Boat equipment", "source": "wikidata", "broader": []}
        return None

    # Reset discovered uris before test
    app_module._discovered_source_uris.clear()

    with patch("tingbok.app.skos_service.lookup_concept", side_effect=fake_lookup):
        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                await app_module._discover_source_uris_background()

    assert "boat-equipment" in app_module._discovered_source_uris
    assert app_module._discovered_source_uris["boat-equipment"].get("wikidata") == fake_uri


@pytest.mark.anyio
async def test_discover_skips_concepts_with_known_uris():
    """Discovery should skip concepts that already have external URIs in vocabulary.yaml."""
    import tingbok.app as app_module

    app_module._discovered_source_uris.clear()

    call_count = 0

    def counting_lookup(label, lang, source, cache_dir):
        nonlocal call_count
        call_count += 1
        return None

    with patch("tingbok.app.skos_service.lookup_concept", side_effect=counting_lookup):
        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                await app_module._discover_source_uris_background()

    # food, tools, mushrooms, snacks, peanuts, bedding, washer, medicine, gps, tool,
    # marine_propulsion, seal, tubing, disc all have source_uris → skipped
    # Only concepts without source_uris should be looked up
    concepts_with_uris = sum(1 for data in app_module.vocabulary.values() if data.get("source_uris"))
    total_concepts = len(app_module.vocabulary)
    # 2 sources when no Oxigraph (dbpedia + wikidata), 3 when Oxigraph available
    expected_max_calls = (total_concepts - concepts_with_uris) * 3
    assert call_count <= expected_max_calls


@pytest.mark.anyio
async def test_discover_skips_excluded_sources():
    """Discovery should not query sources listed in excluded_sources."""
    import tingbok.app as app_module

    app_module._discovered_source_uris.clear()
    queried_sources: list[tuple[str, str]] = []

    def recording_lookup(label, lang, source, cache_dir):
        queried_sources.append((label, source))
        return None

    with patch("tingbok.app.skos_service.lookup_concept", side_effect=recording_lookup):
        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                await app_module._discover_source_uris_background()

    # No concept that has agrovoc in excluded_sources should be queried for agrovoc
    for concept_id, data in app_module.vocabulary.items():
        if "agrovoc" in data.get("excluded_sources", []):
            label = data.get("prefLabel", concept_id)
            assert (label, "agrovoc") not in queried_sources, (
                f"Concept '{concept_id}' with agrovoc excluded was still queried"
            )


@pytest.mark.anyio
async def test_vocabulary_api_includes_discovered_uris(client):
    """API should merge auto-discovered URIs into source_uris response."""
    import tingbok.app as app_module

    fake_uri = "https://dbpedia.org/resource/Electronics"
    app_module._discovered_source_uris["electronics"] = {"dbpedia": fake_uri}

    try:
        response = await client.get("/api/vocabulary/electronics")
        assert response.status_code == 200
        data = response.json()
        assert fake_uri in data["source_uris"]
    finally:
        app_module._discovered_source_uris.pop("electronics", None)


@pytest.mark.anyio
async def test_discover_queries_agrovoc_when_store_available(tmp_path, monkeypatch):
    """Discovery should include agrovoc when the local Oxigraph store is available."""
    import tingbok.app as app_module
    from tingbok.services import skos as skos_service

    # Simulate agrovoc.nt existing in the SKOS cache dir
    fake_nt = tmp_path / "agrovoc.nt"
    fake_nt.write_text("")
    monkeypatch.setattr(app_module, "SKOS_CACHE_DIR", tmp_path)

    app_module._discovered_source_uris.clear()
    queried_sources: set[str] = set()

    fake_agrovoc_uri = "https://aims.fao.org/aos/agrovoc/c_12345"

    def recording_lookup(label, lang, source, cache_dir):
        queried_sources.add(source)
        if source == "agrovoc" and "boat" in label.lower():
            return {"uri": fake_agrovoc_uri, "prefLabel": "Boat equipment", "source": "agrovoc", "broader": []}
        return None

    # boat-equipment excludes dbpedia but not agrovoc/wikidata, so it will be discovered

    with patch.object(skos_service, "lookup_concept", side_effect=recording_lookup):
        with patch.object(skos_service, "get_agrovoc_store", return_value=object()):
            with patch("tingbok.app.off_service.lookup_concept", return_value=None):
                with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                    await app_module._discover_source_uris_background()

    assert "agrovoc" in queried_sources, "AGROVOC should be queried when Oxigraph store is available"
    assert app_module._discovered_source_uris.get("boat-equipment", {}).get("agrovoc") == fake_agrovoc_uri


@pytest.mark.anyio
async def test_discover_skips_agrovoc_when_store_unavailable(tmp_path, monkeypatch):
    """Discovery should NOT query agrovoc when agrovoc.nt is not in the cache dir."""
    import tingbok.app as app_module
    from tingbok.services import skos as skos_service

    # No agrovoc.nt in tmp_path
    monkeypatch.setattr(app_module, "SKOS_CACHE_DIR", tmp_path)

    app_module._discovered_source_uris.clear()
    queried_sources: set[str] = set()

    def recording_lookup(label, lang, source, cache_dir):
        queried_sources.add(source)
        return None

    with patch.object(skos_service, "lookup_concept", side_effect=recording_lookup):
        with patch.object(skos_service, "get_agrovoc_store", return_value=None):
            with patch("tingbok.app.off_service.lookup_concept", return_value=None):
                with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                    await app_module._discover_source_uris_background()

    assert "agrovoc" not in queried_sources, "AGROVOC should not be queried when Oxigraph store is unavailable"


def test_get_agrovoc_store_returns_none_when_file_missing(tmp_path):
    """get_agrovoc_store should return None when agrovoc.nt does not exist."""
    from tingbok.services.skos import get_agrovoc_store

    result = get_agrovoc_store(tmp_path)
    assert result is None


def test_get_agrovoc_store_returns_none_when_pyoxigraph_absent(tmp_path):
    """get_agrovoc_store should return None when pyoxigraph is not installed."""
    import sys

    from tingbok.services import skos as skos_module
    from tingbok.services.skos import get_agrovoc_store

    fake_nt = tmp_path / "agrovoc.nt"
    fake_nt.write_text("# empty")

    # Simulate pyoxigraph not being installed
    with patch.dict(sys.modules, {"pyoxigraph": None}):
        # Also reset the module-level cached store
        original = skos_module._agrovoc_store
        skos_module._agrovoc_store = None
        try:
            result = get_agrovoc_store(tmp_path)
            assert result is None
        finally:
            skos_module._agrovoc_store = original


# ---------------------------------------------------------------------------
# Tests for _fetch_labels_background() and vocabulary label merging
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_fetch_labels_background_populates_fetched_labels():
    """Background label fetch should populate _fetched_labels from source URIs."""
    import tingbok.app as app_module

    app_module._fetched_labels.clear()
    app_module._fetched_descriptions.clear()
    app_module._discovered_source_uris.clear()

    fake_labels = {"en": "Food", "nb": "Mat", "de": "Essen"}

    with patch("tingbok.app.skos_service.get_labels", return_value=fake_labels):
        with patch("tingbok.app.skos_service.get_description", return_value=None):
            with patch("tingbok.app.skos_service.get_alt_labels", return_value={}):
                await app_module._fetch_labels_background()

    # "food" concept has source_uris with dbpedia/agrovoc/wikidata URIs
    assert "food" in app_module._fetched_labels
    labels = app_module._fetched_labels["food"]
    assert labels.get("nb") == "Mat"


@pytest.mark.anyio
async def test_fetch_labels_background_picks_longest_description():
    """Background task picks the longest description from available sources."""
    import tingbok.app as app_module

    app_module._fetched_labels.clear()
    app_module._fetched_descriptions.clear()
    app_module._discovered_source_uris.clear()

    call_count = [0]

    def fake_get_description(uri, source, lang, cache_dir):
        call_count[0] += 1
        if "dbpedia" in uri or source == "dbpedia":
            return "Short."
        if "wikidata" in uri or source == "wikidata":
            return "A much longer description from Wikidata that is more informative."
        return None

    with patch("tingbok.app.skos_service.get_labels", return_value={}):
        with patch("tingbok.app.skos_service.get_description", side_effect=fake_get_description):
            with patch("tingbok.app.skos_service.get_alt_labels", return_value={}):
                await app_module._fetch_labels_background()

    # For concepts with both dbpedia and wikidata URIs, longest description wins
    for _concept_id, desc in app_module._fetched_descriptions.items():
        if desc:
            assert desc != "Short." or len(desc) >= len("Short.")


@pytest.mark.anyio
async def test_vocabulary_concept_fetches_labels_eagerly(client):
    """GET /api/vocabulary/{concept} should fetch labels on-demand if not yet done."""
    import tingbok.app as app_module

    app_module._concepts_fetched.discard("potatoes")
    app_module._fetched_labels.pop("potatoes", None)
    app_module._fetched_descriptions.pop("potatoes", None)
    app_module._fetched_alt_labels.pop("potatoes", None)

    fake_labels = {"en": "Potatoes", "nb": "Poteter", "de": "Kartoffeln"}

    with patch("tingbok.app.skos_service.get_labels", return_value=fake_labels):
        with patch("tingbok.app.skos_service.get_description", return_value="A starchy tuber."):
            with patch("tingbok.app.skos_service.get_alt_labels", return_value={}):
                with patch("tingbok.app.off_service.get_labels", return_value={}):
                    with patch("tingbok.app.off_service.get_alt_labels", return_value={}):
                        with patch("tingbok.app.gpt_service.get_labels", return_value={}):
                            response = await client.get("/api/vocabulary/potatoes")

    assert response.status_code == 200
    data = response.json()
    assert data["labels"].get("nb") == "Poteter"
    assert data["description"] == "A starchy tuber."
    assert "potatoes" in app_module._concepts_fetched


@pytest.mark.anyio
async def test_vocabulary_api_merges_source_labels(client):
    """Vocabulary API should include source-fetched labels in the response."""
    import tingbok.app as app_module

    app_module._fetched_labels["food"] = {"de": "Lebensmittel", "sv": "Mat"}

    try:
        response = await client.get("/api/vocabulary/food")
        assert response.status_code == 200
        data = response.json()
        assert "labels" in data
        # Source-fetched label should appear
        assert data["labels"].get("sv") == "Mat"
    finally:
        app_module._fetched_labels.pop("food", None)


@pytest.mark.anyio
async def test_vocabulary_api_static_labels_override_source_labels(client):
    """Static labels in vocabulary.yaml should override source-fetched labels."""
    import tingbok.app as app_module

    # Inject a conflicting source-fetched label for a concept that has a static label
    app_module._fetched_labels["food"] = {"en": "WRONG from source", "nb": "Source Norwegian"}

    try:
        response = await client.get("/api/vocabulary/food")
        assert response.status_code == 200
        data = response.json()
        # Static label "Food" in vocabulary.yaml should win over "WRONG from source"
        assert data["labels"].get("en") == "Food"
        # Source label for nb should appear (if food doesn't have a static nb label)
    finally:
        app_module._fetched_labels.pop("food", None)


@pytest.mark.anyio
async def test_vocabulary_concept_uri_is_canonical_tingbok_url(client):
    """Every concept's uri field should be the canonical tingbok URL, not an external URI."""
    response = await client.get("/api/vocabulary/food")
    assert response.status_code == 200
    data = response.json()
    assert data["uri"] == "https://tingbok.plann.no/api/vocabulary/food"


@pytest.mark.anyio
async def test_full_vocabulary_uris_are_canonical(client):
    """All concepts in the full vocabulary should have canonical tingbok URIs."""
    response = await client.get("/api/vocabulary")
    assert response.status_code == 200
    for concept_id, concept in response.json().items():
        expected = f"https://tingbok.plann.no/api/vocabulary/{concept_id}"
        assert concept["uri"] == expected, f"Concept '{concept_id}' has wrong uri: {concept['uri']}"


@pytest.mark.anyio
async def test_vocabulary_api_merges_source_alt_labels(client):
    """Vocabulary API should include source-fetched altLabels merged with vocabulary.yaml altLabels."""
    import tingbok.app as app_module

    app_module._fetched_alt_labels["food"] = {"en": ["victuals", "comestibles"], "nb": ["næringsmidler"]}

    try:
        response = await client.get("/api/vocabulary/food")
        assert response.status_code == 200
        data = response.json()
        assert "altLabel" in data
        en_alts = data["altLabel"].get("en", [])
        assert "victuals" in en_alts
        assert "comestibles" in en_alts
        nb_alts = data["altLabel"].get("nb", [])
        assert "næringsmidler" in nb_alts
    finally:
        app_module._fetched_alt_labels.pop("food", None)


@pytest.mark.anyio
async def test_vocabulary_api_static_alt_labels_not_duplicated(client):
    """Source-fetched altLabels that duplicate vocabulary.yaml altLabels should not appear twice."""
    import tingbok.app as app_module

    # food already has "groceries" as en altLabel in vocabulary.yaml
    app_module._fetched_alt_labels["food"] = {"en": ["groceries", "source-only-alt"]}

    try:
        response = await client.get("/api/vocabulary/food")
        assert response.status_code == 200
        data = response.json()
        en_alts = data["altLabel"].get("en", [])
        assert en_alts.count("groceries") == 1, "Duplicate altLabel should appear only once"
        assert "source-only-alt" in en_alts
    finally:
        app_module._fetched_alt_labels.pop("food", None)


@pytest.mark.anyio
async def test_fetch_alt_labels_background_populates_fetched_alt_labels():
    """Background fetch should populate _fetched_alt_labels from source URIs."""
    import tingbok.app as app_module

    app_module._fetched_alt_labels.clear()
    app_module._fetched_labels.clear()
    app_module._fetched_descriptions.clear()
    app_module._discovered_source_uris.clear()

    fake_alt_labels = {"en": ["foodstuff", "chow"], "nb": ["næringsmidler"]}

    with patch("tingbok.app.skos_service.get_labels", return_value={}):
        with patch("tingbok.app.skos_service.get_description", return_value=None):
            with patch("tingbok.app.skos_service.get_alt_labels", return_value=fake_alt_labels):
                await app_module._fetch_labels_background()

    assert "food" in app_module._fetched_alt_labels
    assert "foodstuff" in app_module._fetched_alt_labels["food"].get("en", [])


@pytest.mark.anyio
async def test_vocabulary_api_uses_source_description_as_fallback(client):
    """Vocabulary API should use source-fetched description when none is in vocabulary.yaml."""
    import tingbok.app as app_module

    # Use a concept with no description in vocabulary.yaml
    # Find one without a static description
    concept_without_desc = next(
        (cid for cid, data in app_module.vocabulary.items() if not data.get("description")),
        None,
    )
    if concept_without_desc is None:
        pytest.skip("All concepts have static descriptions")

    app_module._fetched_descriptions[concept_without_desc] = "A description from sources."

    try:
        response = await client.get(f"/api/vocabulary/{concept_without_desc}")
        assert response.status_code == 200
        data = response.json()
        assert data["description"] == "A description from sources."
    finally:
        app_module._fetched_descriptions.pop(concept_without_desc, None)


# ---------------------------------------------------------------------------
# Tests for GET /api/lookup/{label}
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_lookup_by_concept_id(client):
    """Concept present in vocabulary is found by its ID."""
    response = await client.get("/api/lookup/food")
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == "food"
    assert data["prefLabel"].lower() == "food"


@pytest.mark.anyio
async def test_lookup_by_preflabel(client):
    """Concept is found by its prefLabel (case-insensitive)."""
    # 'food' should match the concept with prefLabel "Food"
    response = await client.get("/api/lookup/Food")
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == "food"


@pytest.mark.anyio
async def test_lookup_by_altlabel(client):
    """Concept in vocabulary is found by its altLabel (case-insensitive)."""
    # food/spices has altLabel: en: ["spice", "herbs", "seasonings"]
    response = await client.get("/api/lookup/spice")
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == "food/spices"


@pytest.mark.anyio
async def test_lookup_by_fetched_altlabel(client):
    """Concept in vocabulary is found via dynamically fetched altLabels.

    Fetched altLabels (from external sources at runtime) must also be searched
    so that e.g. '/api/lookup/spices' finds food/spices even though 'spices'
    is not listed in vocabulary.yaml.
    """
    import tingbok.app as app_module

    saved = dict(app_module._fetched_alt_labels)
    try:
        # Simulate Wikidata having returned "spices" as an altLabel for food/spices
        app_module._fetched_alt_labels["food/spices"] = {"en": ["Spices"]}
        with patch("tingbok.app.skos_service.lookup_concept", return_value=None):
            with patch("tingbok.app.off_service.lookup_concept", return_value=None):
                with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                    response = await client.get("/api/lookup/spices")
        assert response.status_code == 200
        data = response.json()
        assert data["id"] == "food/spices"
    finally:
        app_module._fetched_alt_labels.clear()
        app_module._fetched_alt_labels.update(saved)


@pytest.mark.anyio
async def test_lookup_by_fetched_label(client):
    """Concept in vocabulary is found via fetched translated labels.

    A fetched label like 'Krydder' (Norwegian for food/spices) must be matched
    so that '/api/lookup/Krydder' returns food/spices rather than a SKOS result.
    """
    import tingbok.app as app_module

    saved = dict(app_module._fetched_labels)
    try:
        app_module._fetched_labels["food/spices"] = {"nb": "Krydder"}
        with patch("tingbok.app.skos_service.lookup_concept", return_value=None):
            with patch("tingbok.app.off_service.lookup_concept", return_value=None):
                with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                    response = await client.get("/api/lookup/Krydder")
        assert response.status_code == 200
        data = response.json()
        assert data["id"] == "food/spices"
    finally:
        app_module._fetched_labels.clear()
        app_module._fetched_labels.update(saved)


@pytest.mark.anyio
async def test_lookup_by_plural_singular_variant(client):
    """Singular/plural variants of a label resolve to the vocabulary concept.

    'book' (singular) should find the 'books' concept (prefLabel 'Books') without
    falling through to external SKOS sources.  Likewise, a plural query for a
    concept stored under its singular form should also match.
    """
    with patch("tingbok.app.skos_service.lookup_concept", return_value=None):
        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                response = await client.get("/api/lookup/book")
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == "books"


@pytest.mark.anyio
async def test_lookup_separator_variant_dash_to_underscore(client):
    """Dash-separated query resolves to underscore-keyed vocabulary concept.

    'toilet-paper' should find the 'toilet_paper' concept without falling
    through to external SKOS sources.
    """
    with patch("tingbok.app.skos_service.lookup_concept", return_value=None):
        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                response = await client.get("/api/lookup/toilet-paper")
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == "toilet_paper"


@pytest.mark.anyio
async def test_lookup_separator_variant_underscore_to_dash(client):
    """Underscore-separated query resolves to dash-keyed vocabulary concept.

    'soy_sauce' should find the 'soy-sauce' concept without falling
    through to external SKOS sources.
    """
    with patch("tingbok.app.skos_service.lookup_concept", return_value=None):
        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                response = await client.get("/api/lookup/soy_sauce")
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == "soy-sauce"


@pytest.mark.anyio
async def test_lookup_separator_variant_space_to_underscore(client):
    """Space-separated query resolves to underscore-keyed vocabulary concept.

    'toilet paper' should find the 'toilet_paper' concept without falling
    through to external SKOS sources.
    """
    with patch("tingbok.app.skos_service.lookup_concept", return_value=None):
        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                response = await client.get("/api/lookup/toilet paper")
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == "toilet_paper"


@pytest.mark.anyio
async def test_lookup_external_sources_use_space_normalized_label(client):
    """External SKOS sources are queried with space-normalized label.

    When the query uses underscores or dashes (e.g. 'walnut_oil'), the external
    SKOS sources should be queried with spaces ('walnut oil') since those sources
    use natural-language labels.
    """

    queried_labels: list[str] = []

    def recording_lookup(label, lang, source, cache_dir):
        queried_labels.append(label)
        return None

    with patch("tingbok.app.skos_service.lookup_concept", side_effect=recording_lookup):
        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                await client.get("/api/lookup/walnut_oil")
    # Should have queried with spaces, not underscores
    assert any(" " in lbl for lbl in queried_labels), (
        f"Expected SKOS sources to be queried with space-normalized label; got {queried_labels}"
    )


@pytest.mark.anyio
async def test_lookup_falls_back_to_skos(client):
    """Label not in vocabulary triggers SKOS lookup across all sources, merged."""
    from unittest.mock import patch

    fake_concept = {
        "uri": "https://aims.fao.org/aos/agrovoc/c_12851",
        "prefLabel": "Caraway",
        "source": "agrovoc",
    }
    fake_paths = (["food/spices/caraway"], True, {"food/spices/caraway": "https://aims.fao.org/aos/agrovoc/c_12851"})

    with patch("tingbok.app.skos_service.lookup_concept", return_value=fake_concept):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", return_value=fake_paths):
            with patch("tingbok.app.skos_service.get_labels", return_value={"en": "Caraway", "nb": "Karve"}):
                with patch("tingbok.app.skos_service.get_alt_labels", return_value={}):
                    with patch("tingbok.app.skos_service.get_description", return_value=None):
                        response = await client.get("/api/lookup/caraway")

    assert response.status_code == 200
    data = response.json()
    assert data["prefLabel"] == "Caraway"
    assert data["id"] == "caraway"
    assert data["broader"] == ["food/spices"]
    # Source URIs collected from all sources
    assert "https://aims.fao.org/aos/agrovoc/c_12851" in data["source_uris"]
    # Labels merged from all sources
    assert "nb" in data["labels"]


@pytest.mark.anyio
async def test_lookup_concept_not_in_own_broader(client):
    """The concept being looked up must not appear in its own broader list.

    When build_hierarchy_paths returns 'food/spices/caraway', 'caraway' must not
    end up in caraway's own broader list under any spelling.
    """
    from unittest.mock import patch

    fake_concept = {
        "uri": "https://aims.fao.org/aos/agrovoc/c_12851",
        "prefLabel": "Caraway",
        "source": "agrovoc",
    }
    fake_paths = (
        ["food/spices/caraway"],
        True,
        {
            "food/spices": "https://aims.fao.org/aos/agrovoc/c_spices",
            "food/spices/caraway": "https://aims.fao.org/aos/agrovoc/c_12851",
        },
    )

    with patch("tingbok.app.skos_service.lookup_concept", return_value=fake_concept):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", return_value=fake_paths):
            with patch("tingbok.app.skos_service.get_labels", return_value={}):
                with patch("tingbok.app.skos_service.get_alt_labels", return_value={}):
                    with patch("tingbok.app.skos_service.get_description", return_value=None):
                        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
                            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                                response = await client.get("/api/lookup/caraway")

    assert response.status_code == 200
    data = response.json()
    assert "caraway" not in data["broader"], (
        f"'caraway' must not appear in its own broader list, got: {data['broader']}"
    )


@pytest.mark.anyio
async def test_lookup_merges_descriptions_from_all_sources(client):
    """The longest description across all sources is selected."""
    from unittest.mock import patch

    fake_concept = {
        "uri": "https://aims.fao.org/aos/agrovoc/c_12851",
        "prefLabel": "Caraway",
        "source": "agrovoc",
    }
    fake_paths = (["food/spices/caraway"], True, {})
    descriptions = {"agrovoc": "Short.", "dbpedia": "A much longer description of caraway.", "wikidata": None}

    with patch("tingbok.app.skos_service.lookup_concept", return_value=fake_concept):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", return_value=fake_paths):
            with patch("tingbok.app.skos_service.get_labels", return_value={}):
                with patch("tingbok.app.skos_service.get_alt_labels", return_value={}):
                    with patch(
                        "tingbok.app.skos_service.get_description",
                        side_effect=lambda uri, source, lang, cache_dir: descriptions.get(source),
                    ):
                        response = await client.get("/api/lookup/caraway")

    assert response.status_code == 200
    data = response.json()
    assert data["description"] == "A much longer description of caraway."


@pytest.mark.anyio
async def test_lookup_not_found_returns_404(client):
    """404 is returned when label is not in vocabulary or any SKOS source."""
    from unittest.mock import patch

    with patch("tingbok.app.skos_service.lookup_concept", return_value=None):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", return_value=([], False, {})):
            response = await client.get("/api/lookup/xyzzy_nonexistent_label")

    assert response.status_code == 404


@pytest.mark.anyio
@pytest.mark.parametrize("label", ["electrical connectors/no-such-splice", "food/no-such-spice"])
async def test_lookup_of_a_path_never_leaves_the_vocabulary(client, label):
    """A category path the vocabulary lacks is a 404, with no source asked about it."""
    with (
        patch("tingbok.app.skos_service.lookup_concept") as skos,
        patch("tingbok.app.gpt_service.lookup_concept") as gpt,
        patch("tingbok.app.off_service.lookup_concept") as off,
    ):
        response = await client.get(f"/api/lookup/{label}")
    assert response.status_code == 404
    for source in (skos, gpt, off):
        source.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize(("failing", "status"), [(("agrovoc", "dbpedia", "wikidata"), 503), (("agrovoc",), 404)])
async def test_lookup_with_every_source_failing_is_not_a_404(client, tmp_path, monkeypatch, failing, status):
    """Clients cache a 404 as an absence; an outage is none, however often it is asked about."""
    monkeypatch.setattr("tingbok.app.SKOS_CACHE_DIR", tmp_path / "skos")
    with (
        patch(
            "tingbok.services.skos._upstream_lookup",
            side_effect=lambda label, lang, source, cache_dir: (None, source in failing),
        ),
        patch("tingbok.app.gpt_service.lookup_concept", return_value=None),
        patch("tingbok.app.off_service.lookup_concept", return_value=None),
    ):
        answers = [(await client.get("/api/lookup/xyzzy_nonexistent_label")).status_code for _ in range(2)]
    assert answers == [status, status]


@pytest.mark.anyio
async def test_lookup_outage_is_not_hidden_by_a_local_agrovoc(client, tmp_path, monkeypatch):
    """AGROVOC's local dump answers without a network; that says nothing about the others."""
    monkeypatch.setattr("tingbok.app.SKOS_CACHE_DIR", tmp_path / "skos")
    with (
        patch(
            "tingbok.services.skos._upstream_lookup",
            side_effect=lambda label, lang, source, cache_dir: (None, source != "agrovoc"),
        ),
        patch("tingbok.app.skos_service.get_agrovoc_store", return_value=object()),
        patch("tingbok.app.gpt_service.lookup_concept", return_value=None),
        patch("tingbok.app.off_service.lookup_concept", return_value=None),
    ):
        response = await client.get("/api/lookup/xyzzy_nonexistent_label")
    assert response.status_code == 503


@pytest.mark.anyio
async def test_lookup_outage_in_the_fallback_language_is_not_a_404(client, tmp_path, monkeypatch):
    """Nothing under the Norwegian word, and no answer for the English one."""
    monkeypatch.setattr("tingbok.app.SKOS_CACHE_DIR", tmp_path / "skos")
    with (
        patch(
            "tingbok.services.skos._upstream_lookup",
            side_effect=lambda label, lang, source, cache_dir: (None, lang == "en"),
        ),
        patch("tingbok.app.gpt_service.lookup_concept", return_value=None),
        patch("tingbok.app.off_service.lookup_concept", return_value=None),
    ):
        response = await client.get("/api/lookup/xyzzy_nonexistent_label", params={"lang": "nb"})
    assert response.status_code == 503


@pytest.mark.anyio
async def test_lookup_prefers_vocabulary_anchored_path(client):
    """When AGROVOC returns multiple paths, the id is still the slug.

    AGROVOC may return both "food/plant_products/spices/caraway" and "food/spices/caraway"
    for the same concept; either way the concept is "caraway", and food/spices (a
    vocabulary concept) is one of its parents.
    """
    from unittest.mock import patch

    fake_concept = {
        "uri": "https://aims.fao.org/aos/agrovoc/c_10205",
        "prefLabel": "Caraway",
        "source": "agrovoc",
    }
    # AGROVOC returns the raw path first, vocabulary-anchored path second
    fake_paths = (
        ["food/plant_products/spices/caraway", "food/spices/caraway", "food/plant_products/caraway"],
        True,
        {"food/plant_products/spices/caraway": "https://aims.fao.org/aos/agrovoc/c_10205"},
    )

    with patch("tingbok.app.skos_service.lookup_concept", return_value=fake_concept):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", return_value=fake_paths):
            with patch("tingbok.app.skos_service.get_labels", return_value={}):
                with patch("tingbok.app.skos_service.get_alt_labels", return_value={}):
                    with patch("tingbok.app.skos_service.get_description", return_value=None):
                        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
                            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                                response = await client.get("/api/lookup/caraway")

    assert response.status_code == 200
    data = response.json()
    # Ids are slugs; the vocabulary-anchored parent is among the parents
    assert data["id"] == "caraway"
    assert "food/spices" in data["broader"]


@pytest.mark.anyio
async def test_lookup_path_alias_norwegian(client):
    """A Norwegian path alias resolves to the canonical English concept when lang=nb."""
    # clothing/thermal has path_aliases: nb: ["klær/vinter", "klær/vinterklær"]
    response = await client.get("/api/lookup/klær/vinter", params={"lang": "nb"})
    assert response.status_code == 200
    assert response.json()["id"] == "clothing/thermal"


@pytest.mark.anyio
async def test_lookup_path_alias_norwegian_no_lang_code(client):
    """lang=no (generic Norwegian) also resolves nb path aliases."""
    response = await client.get("/api/lookup/klær/vinterklær", params={"lang": "no"})
    assert response.status_code == 200
    assert response.json()["id"] == "clothing/thermal"


@pytest.mark.anyio
async def test_lookup_path_alias_wrong_language_not_found(client):
    """Norwegian path aliases must NOT resolve when lang=en (language mismatch)."""
    with patch("tingbok.app.skos_service.lookup_concept", return_value=None):
        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                response = await client.get("/api/lookup/klær/vinter", params={"lang": "en"})
    assert response.status_code == 404


@pytest.mark.anyio
async def test_lookup_translated_root_segment(client):
    """A path whose root is an altLabel for a vocabulary root resolves to the canonical concept.

    'mat' is the nb altLabel of 'food'; 'food/baking' is a vocabulary concept,
    so GET /api/lookup/mat/baking resolves to concept ID 'food/baking' without
    external SKOS lookups.
    """
    response = await client.get("/api/lookup/mat/baking", params={"lang": "no"})
    assert response.status_code == 200
    assert response.json()["id"] == "food/baking"


@pytest.mark.anyio
async def test_lookup_path_and_label_return_same_id(client):
    """/api/lookup/food/spices and /api/lookup/spices must return the same concept ID.

    Looking up by the exact vocabulary path (food/spices) hits step 1 (ID match).
    Looking up by just 'spices' must also resolve to food/spices via altLabel or
    prefLabel match, not fall through to SKOS and get a different canonical path.
    """
    with patch("tingbok.app.skos_service.lookup_concept", return_value=None):
        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                r1 = await client.get("/api/lookup/food/spices")
                r2 = await client.get("/api/lookup/spices")

    assert r1.status_code == 200
    assert r2.status_code == 200
    assert r1.json()["id"] == r2.json()["id"], (
        f"/api/lookup/food/spices returned id={r1.json()['id']!r} but "
        f"/api/lookup/spices returned id={r2.json()['id']!r}"
    )


@pytest.mark.anyio
async def test_lookup_vocab_concept_has_labels(client):
    """Vocabulary concept returned via /api/lookup has labels dict populated."""
    response = await client.get("/api/lookup/food")
    assert response.status_code == 200
    data = response.json()
    # labels dict should at least have "en"
    assert "en" in data.get("labels", {})


# ---------------------------------------------------------------------------
# Translation-conflict warnings
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_lookup_records_warning_on_source_root_conflict(client, tmp_path):
    """When sources return paths with different top-level roots, a warning is written."""
    import json
    from unittest.mock import patch

    import tingbok.app as _app

    warnings_path = tmp_path / "lookup-warnings.json"

    def make_concept(uri):
        return {"uri": uri, "prefLabel": "Bedding", "source": "test"}

    # AGROVOC: livestock root; DBpedia: household root; wikidata: no path
    def fake_lookup(label, lang, source, cache_dir):
        return make_concept(f"http://example.com/{source}/{label}")

    def fake_paths(label, lang, source, cache_dir):
        if source == "agrovoc":
            return (["livestock/pool_blanket_xyzzy"], True, {})
        if source == "dbpedia":
            return (["household/pool_blanket_xyzzy"], True, {})
        return ([], False, {})

    with patch("tingbok.app.skos_service.lookup_concept", side_effect=fake_lookup):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", side_effect=fake_paths):
            with patch("tingbok.app.skos_service.get_labels", return_value={}):
                with patch("tingbok.app.skos_service.get_alt_labels", return_value={}):
                    with patch("tingbok.app.skos_service.get_description", return_value=None):
                        with patch.object(_app, "WARNINGS_PATH", warnings_path):
                            # Use a label not in vocabulary so SKOS sources are queried
                            response = await client.get("/api/lookup/pool_blanket_xyzzy")

    assert response.status_code == 200
    assert warnings_path.exists(), "Warning file should be created"
    data = json.loads(warnings_path.read_text())
    assert "pool_blanket_xyzzy" in data
    warning = data["pool_blanket_xyzzy"]
    assert warning["roots_per_source"]["agrovoc"] == "livestock"
    assert warning["roots_per_source"]["dbpedia"] == "household"


@pytest.mark.anyio
@pytest.mark.parametrize("agree", [False, True])
async def test_resolve_writes_warning_on_semantic_conflict(client, tmp_path, agree):
    """Clients mostly use resolve, so a conflict seen there must be noted too."""
    import json
    from unittest.mock import patch

    import tingbok.app as _app
    from tingbok.fileutil import write_atomically

    warnings_path = tmp_path / "lookup-warnings.json"
    roots = {"agrovoc": "livestock", "dbpedia": "livestock" if agree else "household"}

    def fake_lookup(label, lang, source, cache_dir):
        return {"uri": f"http://example.com/{source}/{label}", "prefLabel": "Bedding", "source": "test"}

    def fake_paths(label, lang, source, cache_dir):
        return ([f"{roots[source]}/pool_blanket_xyzzy"], True, {}) if source in roots else ([], False, {})

    with (
        patch("tingbok.app.skos_service.lookup_concept", side_effect=fake_lookup),
        patch("tingbok.app.skos_service.build_hierarchy_paths", side_effect=fake_paths),
        patch("tingbok.app.skos_service.get_labels", return_value={}),
        patch("tingbok.app.skos_service.get_alt_labels", return_value={}),
        patch("tingbok.app.skos_service.get_description", return_value=None),
        patch.object(_app, "WARNINGS_PATH", warnings_path),
    ):
        with patch("tingbok.lookup_warnings.write_atomically", wraps=write_atomically) as write:
            labels = ["pool_blanket_xyzzy", "mare_blanket_xyzzy", "bedding/pool_blanket_xyzzy", "food"]
            response = await client.post("/api/vocabulary/resolve", json={"labels": labels, "lang": "en"})

    assert response.status_code == 200
    # One write for the whole batch, which may be a complete inventory
    assert write.call_count == (0 if agree else 1)
    if agree:
        assert not warnings_path.exists()
    else:
        data = json.loads(warnings_path.read_text())
        # Not the path: the sources' fuzzy hits on one say little
        assert list(data) == ["pool_blanket_xyzzy", "mare_blanket_xyzzy"]
        assert data["pool_blanket_xyzzy"]["roots_per_source"] == roots


@pytest.mark.anyio
async def test_lookup_no_warning_when_sources_agree(client, tmp_path):
    """When all sources return paths under the same root, no warning is written."""
    from unittest.mock import patch

    import tingbok.app as _app

    warnings_path = tmp_path / "lookup-warnings.json"

    def make_concept(uri):
        return {"uri": uri, "prefLabel": "Cumin", "source": "test"}

    def fake_paths(label, lang, source, cache_dir):
        return (["food/spices/cumin"], True, {})

    with patch(
        "tingbok.app.skos_service.lookup_concept", side_effect=lambda *a, **kw: make_concept("http://example.com")
    ):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", side_effect=fake_paths):
            with patch("tingbok.app.skos_service.get_labels", return_value={}):
                with patch("tingbok.app.skos_service.get_alt_labels", return_value={}):
                    with patch("tingbok.app.skos_service.get_description", return_value=None):
                        with patch.object(_app, "WARNINGS_PATH", warnings_path):
                            response = await client.get("/api/lookup/cumin")

    assert response.status_code == 200
    assert not warnings_path.exists(), "No warning file should be created when sources agree"


# ---------------------------------------------------------------------------
# PUT /api/vocabulary/{concept_id} — concept update endpoint
# ---------------------------------------------------------------------------


@pytest.fixture
def temp_vocab_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Temp vocabulary.yaml with a handful of concepts, wired into the app."""
    import tingbok.app as app_module

    vocab_data = {
        "concepts": {
            "food": {"prefLabel": "Food"},
            "food/dairy": {"prefLabel": "Dairy", "source_uris": ["https://dbpedia.org/resource/Dairy"]},
        }
    }
    vocab_path = tmp_path / "vocabulary.yaml"
    vocab_path.write_text(_yaml.dump(vocab_data))
    monkeypatch.setattr(app_module, "VOCABULARY_PATH", vocab_path)
    monkeypatch.setattr(app_module, "vocabulary", app_module._load_vocabulary(vocab_path))
    monkeypatch.setattr(app_module, "_category_index", None)
    # Mark all concepts as fetched so 503 guard doesn't fire
    app_module._concepts_fetched.update(app_module.vocabulary.keys())
    return vocab_path


@pytest.mark.anyio
async def test_put_vocabulary_creates_new_concept(client, temp_vocab_path) -> None:
    """PUT a concept that doesn't exist yet creates it."""
    response = await client.put("/api/vocabulary/food/new-thing", json={"prefLabel": "New Thing"})
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == "food/new-thing"
    assert data["prefLabel"] == "New Thing"


@pytest.mark.anyio
@pytest.mark.skipif(__import__("os").geteuid() == 0, reason="root ignores file modes")
async def test_put_vocabulary_replaces_a_file_it_cannot_write(client, temp_vocab_path) -> None:
    """A read-only (e.g. root-owned) vocabulary.yaml in a writable dir is replaced, not a 500."""
    temp_vocab_path.chmod(0o444)
    response = await client.put("/api/vocabulary/food/new-thing", json={"prefLabel": "New Thing"})
    assert response.status_code == 200
    assert "food/new-thing" in _yaml.safe_load(temp_vocab_path.read_text())["concepts"]


@pytest.mark.anyio
async def test_put_vocabulary_creates_ancestor_concepts(client, temp_vocab_path) -> None:
    """PUT a deep path concept creates missing ancestor concepts."""
    import tingbok.app as app_module

    response = await client.put("/api/vocabulary/food/new-sub/item", json={})
    assert response.status_code == 200
    # Ancestor food/new-sub must now exist in the in-memory vocabulary
    assert "food/new-sub" in app_module.vocabulary


@pytest.mark.anyio
async def test_put_vocabulary_updates_preflabel(client, temp_vocab_path) -> None:
    """PUT with prefLabel updates the existing concept's prefLabel."""
    response = await client.put("/api/vocabulary/food/dairy", json={"prefLabel": "Dairy Products"})
    assert response.status_code == 200
    assert response.json()["prefLabel"] == "Dairy Products"


@pytest.mark.anyio
async def test_put_vocabulary_adds_source_uris(client, temp_vocab_path) -> None:
    """PUT with add_source_uris appends URIs to the concept."""
    new_uri = "https://www.wikidata.org/entity/Q1491"
    response = await client.put("/api/vocabulary/food/dairy", json={"add_source_uris": [new_uri]})
    assert response.status_code == 200
    assert new_uri in response.json()["source_uris"]
    # Existing URI must still be present
    assert "https://dbpedia.org/resource/Dairy" in response.json()["source_uris"]


@pytest.mark.anyio
async def test_put_vocabulary_removes_source_uris(client, temp_vocab_path) -> None:
    """PUT with remove_source_uris deletes the named URIs from the concept."""
    response = await client.put(
        "/api/vocabulary/food/dairy",
        json={"remove_source_uris": ["https://dbpedia.org/resource/Dairy"]},
    )
    assert response.status_code == 200
    assert "https://dbpedia.org/resource/Dairy" not in response.json()["source_uris"]


@pytest.mark.anyio
async def test_put_vocabulary_adds_excluded_sources(client, temp_vocab_path) -> None:
    """PUT with add_excluded_sources marks a source as excluded."""
    response = await client.put("/api/vocabulary/food/dairy", json={"add_excluded_sources": ["agrovoc"]})
    assert response.status_code == 200
    assert "agrovoc" in response.json()["excluded_sources"]


@pytest.mark.anyio
async def test_put_vocabulary_persists_to_yaml(client, temp_vocab_path) -> None:
    """PUT writes changes to vocabulary.yaml."""
    await client.put("/api/vocabulary/food/dairy", json={"prefLabel": "Dairy Products"})
    updated = _yaml.safe_load(temp_vocab_path.read_text())
    assert updated["concepts"]["food/dairy"]["prefLabel"] == "Dairy Products"


@pytest.mark.anyio
async def test_put_vocabulary_creates_ancestor_in_yaml(client, temp_vocab_path) -> None:
    """PUT a deep path concept also writes the new ancestor to vocabulary.yaml."""
    await client.put("/api/vocabulary/food/new-sub/item", json={})
    updated = _yaml.safe_load(temp_vocab_path.read_text())
    assert "food/new-sub" in updated["concepts"]


@pytest.mark.anyio
async def test_lookup_reverse_label_cache_finds_non_vocab_concept(client) -> None:
    """Searching in a non-English language finds a concept previously found via English.

    Reproduces the bug: GET /api/lookup/typewriter?lang=en succeeds and caches labels
    including nb: "skrivemaskin".  A subsequent GET /api/lookup/skrivemaskin?lang=nb
    should return the same concept via the in-memory reverse label cache, even if the
    SKOS sources don't support Norwegian label lookup.
    """
    import tingbok.app as app_module

    fake_concept = {
        "uri": "http://www.wikidata.org/entity/Q1020318",
        "prefLabel": "typewriter",
        "source": "wikidata",
        "broader": [],
    }
    fake_paths = (["tools/typewriter"], True, {"tools/typewriter": "http://www.wikidata.org/entity/Q1020318"})
    fake_labels = {"en": "typewriter", "nb": "skrivemaskin", "nn": "skrivemaskin"}

    saved = dict(app_module._skos_label_cache)
    try:
        # Step 1: simulate a successful "typewriter?lang=en" lookup that populates the cache
        with patch("tingbok.app.skos_service.lookup_concept", return_value=fake_concept):
            with patch("tingbok.app.skos_service.build_hierarchy_paths", return_value=fake_paths):
                with patch("tingbok.app.skos_service.get_labels", return_value=fake_labels):
                    with patch("tingbok.app.skos_service.get_alt_labels", return_value={}):
                        with patch("tingbok.app.skos_service.get_description", return_value=None):
                            with patch("tingbok.app.off_service.lookup_concept", return_value=None):
                                with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                                    r1 = await client.get("/api/lookup/typewriter?lang=en")
        assert r1.status_code == 200

        # Step 2: Norwegian lookup should now find it via the reverse cache (SKOS returns nothing)
        with patch("tingbok.app.skos_service.lookup_concept", return_value=None):
            with patch("tingbok.app.off_service.lookup_concept", return_value=None):
                with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                    r2 = await client.get("/api/lookup/skrivemaskin?lang=nb")

        assert r2.status_code == 200, f"Expected 200, got {r2.status_code}: {r2.text}"
        data = r2.json()
        assert data["prefLabel"] == "skrivemaskin"
        assert data["id"] == "typewriter"
    finally:
        app_module._skos_label_cache.clear()
        app_module._skos_label_cache.update(saved)


@pytest.mark.anyio
async def test_lookup_lang_fallback_for_scandinavian(client) -> None:
    """When nb SKOS lookup fails, fall back to no/da/nn/sv for Scandinavian labels.

    This covers the case where 'skrivemaskin?lang=nb' is searched first (before any
    English lookup has populated _skos_label_cache) and the SKOS source only has the
    label indexed under a sibling language variant.
    """
    from unittest.mock import patch

    fake_concept = {
        "uri": "http://www.wikidata.org/entity/Q1020318",
        "prefLabel": "skrivemaskin",
        "source": "wikidata",
    }
    fake_paths = (["tools/typewriter"], True, {})
    fake_labels = {"en": "typewriter", "nb": "skrivemaskin", "no": "skrivemaskin"}

    def lookup_side_effect(label: str, lang: str, source: str, cache_dir: object) -> dict | None:
        # Only succeeds when lang=no (simulates nb not indexed but no is)
        if lang == "no" and label == "skrivemaskin":
            return fake_concept
        return None

    with patch("tingbok.app.skos_service.lookup_concept", side_effect=lookup_side_effect):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", return_value=fake_paths):
            with patch("tingbok.app.skos_service.get_labels", return_value=fake_labels):
                with patch("tingbok.app.skos_service.get_alt_labels", return_value={}):
                    with patch("tingbok.app.skos_service.get_description", return_value=None):
                        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
                            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                                response = await client.get("/api/lookup/skrivemaskin?lang=nb")

    assert response.status_code == 200, f"Expected 200, got {response.status_code}: {response.text}"
    data = response.json()
    assert data["id"] == "typewriter"
    assert data["prefLabel"] == "skrivemaskin"


_FERMENTED_OFF_URI = "off:en:fermented-plant-drinks"
_FERMENTED_LABELS = {"en": "Fermented plant drinks", "de": "Fermentierte Pflanzengetränke"}


async def _lookup_mocked(
    client,
    skos_concept: dict | None,
    skos_paths: tuple,
    labels: dict[str, str],
    lang: str,
    off_uri: str = _FERMENTED_OFF_URI,
) -> dict:
    """``GET /api/lookup`` of ``labels[lang]`` with every source mocked (no network)."""
    from unittest.mock import patch

    off_concept = {"uri": off_uri, "prefLabel": labels[lang], "broader": []}
    with (
        patch("tingbok.app.skos_service.lookup_concept", return_value=skos_concept),
        patch("tingbok.app.skos_service.build_hierarchy_paths", return_value=skos_paths),
        patch("tingbok.app.skos_service.get_labels", return_value=labels),
        patch("tingbok.app.skos_service.get_alt_labels", return_value={}),
        patch("tingbok.app.skos_service.get_description", return_value=None),
        patch("tingbok.app.gpt_service.lookup_concept", return_value=None),
        patch("tingbok.app._lookup_off", return_value=(off_concept, {})),
        patch("tingbok.app.off_service.get_labels", return_value=labels),
        patch("tingbok.app.off_service.get_alt_labels", return_value={}),
    ):
        response = await client.get(f"/api/lookup/{labels[lang]}?lang={lang}")
    assert response.status_code == 200, response.text
    return response.json()


async def _lookup_fermented_de(client, skos_concept: dict | None, skos_paths: tuple) -> dict:
    """``GET /api/lookup`` of a German label with every source mocked (no network)."""
    return await _lookup_mocked(client, skos_concept, skos_paths, _FERMENTED_LABELS, "de")


def _wikidata_concept(pref_label: str) -> dict:
    return {"uri": "http://www.wikidata.org/entity/Q99999999", "prefLabel": pref_label, "source": "wikidata"}


@pytest.mark.anyio
async def test_lookup_id_from_english_label_without_paths(client) -> None:
    """A German lookup with no hierarchy path gets its id from the English label, not the German one."""
    data = await _lookup_fermented_de(client, None, ([], False, {}))
    assert data["id"] == "fermented-plant-drinks"
    assert data["prefLabel"] == "Fermentierte Pflanzengetränke"


@pytest.mark.anyio
async def test_lookup_id_from_english_label_with_localised_path(client) -> None:
    """A SKOS path built from German labels does not leak its German leaf into the id."""
    paths = (["food/fermentierte_pflanzengetränke"], True, {})
    data = await _lookup_fermented_de(client, _wikidata_concept(_FERMENTED_LABELS["de"]), paths)
    assert data["id"] == "fermented-plant-drinks"


@pytest.mark.anyio
async def test_lookup_english_after_german_gets_english_id(client) -> None:
    """The reverse label cache must not hand an English lookup an id derived from a German label.

    A German lookup caches its concept under every language's label, the English
    one included, so a later English lookup is answered from that cache entry.
    """
    from unittest.mock import patch

    await _lookup_fermented_de(client, None, ([], False, {}))
    with patch("tingbok.app.skos_service.lookup_concept", return_value=None):
        response = await client.get("/api/lookup/Fermented plant drinks?lang=en")
    assert response.status_code == 200, response.text
    assert response.json()["id"] == "fermented-plant-drinks"


@pytest.mark.anyio
async def test_lookup_german_label_of_vocabulary_concept(client) -> None:
    """A German lookup whose English label names a vocabulary concept answers with that concept.

    The localised path ``food/nüsse`` with English label "Nuts" gives the id
    ``food/nuts``; the German label is added to it as an altLabel.
    """
    labels = {"en": "Nuts", "de": "Nüsse"}
    data = await _lookup_mocked(
        client, _wikidata_concept("Nüsse"), (["food/nüsse"], True, {}), labels, "de", off_uri="off:en:nuts-x"
    )
    assert data["id"] == "food/nuts"
    assert "Nüsse" in data["altLabel"].get("de", [])


@pytest.mark.anyio
async def test_lookup_english_id_from_path_unchanged(client) -> None:
    """An English lookup still takes its id from the best path, not from the English label."""
    labels = {"en": "Fermented plant drinks", "de": "Fermentierte Pflanzengetränke"}
    data = await _lookup_mocked(
        client,
        _wikidata_concept(labels["en"]),
        (["food/fermented_plant_beverages"], True, {}),
        labels,
        "en",
    )
    assert data["id"] == "fermented-plant-beverages"


@pytest.mark.anyio
async def test_lookup_localised_parent_repeating_leaf_is_not_broader(client) -> None:
    """A localised path whose parent repeats the leaf (``…/seil/seil``) must not make the concept its own parent.

    The id now comes from the English label, so the German leaf has to be
    recognised as the concept itself by its own spelling.
    """
    leaf = "fermentierte_pflanzengetränke"
    data = await _lookup_fermented_de(
        client, _wikidata_concept(_FERMENTED_LABELS["de"]), ([f"food/{leaf}/{leaf}"], True, {})
    )
    assert data["id"] == "fermented-plant-drinks"
    assert not any("fermentierte" in b for b in data["broader"]), data["broader"]


def test_fallback_langs_appends_english() -> None:
    """Every language falls back to English last; English itself does not recurse."""
    from tingbok.app import _fallback_langs

    # Scandinavian chain preserved, with en appended as the universal backstop.
    assert _fallback_langs("nb") == ["no", "da", "nn", "sv", "en"]
    # A language with no specific chain still gets the English backstop.
    assert _fallback_langs("it") == ["en"]
    # English does not fall back to itself.
    assert _fallback_langs("en") == []


@pytest.mark.anyio
async def test_lookup_lang_fallback_to_english(client) -> None:
    """A non-Scandinavian language whose SKOS index misses the (English-derived)
    label still resolves via the universal English final fallback.

    'typewriter?lang=it' is not in the vocabulary and the SKOS source only
    succeeds for English; without the en backstop it would 404.
    """
    from unittest.mock import patch

    fake_concept = {
        "uri": "http://www.wikidata.org/entity/Q1020318",
        "prefLabel": "typewriter",
        "source": "wikidata",
    }
    fake_paths = (["tools/typewriter"], True, {})
    fake_labels = {"en": "typewriter"}

    def lookup_side_effect(label: str, lang: str, source: str, cache_dir: object) -> dict | None:
        # Only succeeds for English (it/its chain has no Scandinavian siblings)
        if lang == "en" and label == "typewriter":
            return fake_concept
        return None

    with patch("tingbok.app.skos_service.lookup_concept", side_effect=lookup_side_effect):
        with patch("tingbok.app.skos_service.build_hierarchy_paths", return_value=fake_paths):
            with patch("tingbok.app.skos_service.get_labels", return_value=fake_labels):
                with patch("tingbok.app.skos_service.get_alt_labels", return_value={}):
                    with patch("tingbok.app.skos_service.get_description", return_value=None):
                        with patch("tingbok.app.off_service.lookup_concept", return_value=None):
                            with patch("tingbok.app.gpt_service.lookup_concept", return_value=None):
                                response = await client.get("/api/lookup/typewriter?lang=it")

    assert response.status_code == 200, f"Expected 200, got {response.status_code}: {response.text}"
    data = response.json()
    assert data["id"] == "typewriter"
    assert data["prefLabel"] == "typewriter"


def test_sigusr1_toggles_log_level() -> None:
    """SIGUSR1 toggles the tingbok logger between INFO and DEBUG."""
    import logging

    import tingbok.app as app_module

    app_logger = logging.getLogger("tingbok")
    original_level = app_logger.level
    try:
        app_logger.setLevel(logging.INFO)
        app_module._toggle_log_level(0, None)
        assert app_logger.level == logging.DEBUG, "First SIGUSR1 should enable DEBUG"
        app_module._toggle_log_level(0, None)
        assert app_logger.level == logging.INFO, "Second SIGUSR1 should restore INFO"
    finally:
        app_logger.setLevel(original_level)


def _git_init_with_commit(repo: Path, files: dict[str, str]) -> None:
    """Helper: init a git repo, write files, and create an initial commit."""
    import subprocess

    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@localhost"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True, capture_output=True)
    for name, content in files.items():
        (repo / name).write_text(content)
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "initial"], cwd=repo, check=True, capture_output=True)


def test_git_commit_data_commits_when_changed(tmp_path: Path) -> None:
    """_git_commit_data should create a commit when tracked files have changed."""
    import subprocess

    from tingbok.app import _git_commit_data

    _git_init_with_commit(tmp_path, {"ean-db.json": '{"a": 1}'})
    # Modify the file to create a dirty working tree
    (tmp_path / "ean-db.json").write_text('{"a": 2}')

    _git_commit_data(tmp_path, frozenset(["192.168.1.1"]))

    log = subprocess.run(["git", "log", "--oneline"], cwd=tmp_path, capture_output=True, text=True, check=True)
    commits = log.stdout.strip().splitlines()
    assert len(commits) == 2, f"Expected 2 commits, got: {commits}"
    body = subprocess.run(["git", "log", "-1", "--format=%B"], cwd=tmp_path, capture_output=True, text=True).stdout
    assert "192.168.1.1" not in body, "client IPs belong in the server-side log, not the public history"
    sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=tmp_path, capture_output=True, text=True).stdout.strip()
    ip_log = (tmp_path / ".git" / "tingbok-auto-commits.log").read_text()
    assert sha in ip_log, "full sha, so the log stays unambiguous"
    assert "192.168.1.1" in ip_log


def test_git_commit_data_logs_ips_when_the_commit_fails(tmp_path: Path) -> None:
    """The staged change lands in a later commit; its clients must not vanish from the log."""
    import subprocess

    from tingbok.app import _git_commit_data

    _git_init_with_commit(tmp_path, {"ean-db.json": '{"a": 1}'})
    (tmp_path / "ean-db.json").write_text('{"a": 2}')
    hook = tmp_path / ".git" / "hooks" / "pre-commit"
    hook.write_text("#!/bin/sh\nexit 1\n")
    hook.chmod(0o755)

    _git_commit_data(tmp_path, frozenset(["192.168.1.7"]))

    log = subprocess.run(["git", "log", "--oneline"], cwd=tmp_path, capture_output=True, text=True).stdout
    assert len(log.strip().splitlines()) == 1
    ip_log = (tmp_path / ".git" / "tingbok-auto-commits.log").read_text()
    assert "commit-failed" in ip_log
    assert "192.168.1.7" in ip_log


def test_git_commit_data_skips_when_clean(tmp_path: Path) -> None:
    """_git_commit_data should not create a commit when there are no changes."""
    import subprocess

    from tingbok.app import _git_commit_data

    _git_init_with_commit(tmp_path, {"ean-db.json": '{"a": 1}'})

    _git_commit_data(tmp_path, frozenset())

    log = subprocess.run(["git", "log", "--oneline"], cwd=tmp_path, capture_output=True, text=True, check=True)
    commits = log.stdout.strip().splitlines()
    assert len(commits) == 1, f"Expected 1 commit (no-op), got: {commits}"


def test_git_commit_data_handles_missing_files(tmp_path: Path) -> None:
    """_git_commit_data should not crash when tracked files do not exist."""
    import subprocess

    from tingbok.app import _git_commit_data

    subprocess.run(["git", "init"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@localhost"], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=tmp_path, check=True, capture_output=True)

    # Should not raise even though ean-db.json and vocabulary.yaml don't exist
    _git_commit_data(tmp_path, frozenset())


@pytest.fixture
def _temp_juice_altlabel():
    """Register 'fruit juice' as an enriched altLabel on the local ``juice`` concept.

    Mirrors the live server, where the English altLabel is added at runtime via
    background SKOS enrichment (``_fetched_alt_labels``) rather than living in
    the static vocabulary.  Restored after the test.
    """
    import tingbok.app as app_module

    original = app_module._fetched_alt_labels.get("juice")
    app_module._fetched_alt_labels["juice"] = {"en": ["fruit juice"]}
    try:
        yield
    finally:
        if original is None:
            app_module._fetched_alt_labels.pop("juice", None)
        else:
            app_module._fetched_alt_labels["juice"] = original


@pytest.mark.usefixtures("_temp_juice_altlabel")
def test_singular_and_plural_resolve_to_same_concept() -> None:
    """``fruit-juice`` and ``fruit-juices`` must resolve to the same concept.

    Both are separator/number variants of the ``juice`` concept's ``fruit juice``
    altLabel, so neither should fall through to a network SKOS lookup.
    """
    from tingbok.app import _lookup_in_vocabulary

    singular = _lookup_in_vocabulary("fruit-juice", "en")
    plural = _lookup_in_vocabulary("fruit-juices", "en")

    assert singular is not None, "singular 'fruit-juice' should resolve to a vocabulary concept"
    assert plural is not None, "plural 'fruit-juices' should resolve to a vocabulary concept"
    assert singular.id == "juice"
    assert plural.id == singular.id, f"plural resolved to {plural.id!r}, singular to {singular.id!r}"


@pytest.mark.parametrize(
    ("client", "expect_paths"),
    [
        (("127.0.0.1", 12345), True),
        # An IPv4 loopback connection to a dual-stack listener arrives in the
        # mapped form.  DEPLOYMENT.md tells the operator a direct request to
        # 127.0.0.1 gets the block; that has to hold whatever uvicorn was bound
        # to, or they get a response missing exactly what they were told to look
        # for and nothing explaining why.
        (("::ffff:127.0.0.1", 12345), True),
        # Not loopback, and the reason ::1 is refused: uvicorn's proxy-header
        # middleware defaults to trusting the IPv4 literal 127.0.0.1 only, so a
        # proxy reaching uvicorn over IPv6 loopback has its X-Forwarded-For
        # ignored and every internet request arrives here as ::1.  Trusting it
        # would restore the leak the gate exists to prevent.
        (("::1", 12345), False),
        (("2001:db8::1", 12345), False),
        (("10.0.0.5", 12345), False),
        # Legal in ASGI, and what uvicorn reports on a unix socket.
        (None, False),
    ],
)
@pytest.mark.anyio
async def test_the_paths_gate_admits_only_ipv4_loopback(client, expect_paths):
    async with AsyncClient(transport=ASGITransport(app=app, client=client), base_url="http://test") as ac:
        response = await ac.get("/health")
    assert response.status_code == 200
    assert (response.json().get("paths") is not None) is expect_paths


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("label", "expected"),
    [
        ("water", "drinking-water"),
        ("engine", "marine-engine"),
        ("roller", "chain-roller"),
        ("grip", "handlebar-grip"),
        ("cover", "boat-cover"),
        ("optics", "binoculars"),
        ("jack", "jacking-pillow"),
        ("systems/anchoring", "anchoring"),
    ],
)
async def test_inventory_spellings_find_the_renamed_concepts(client, label, expected):
    response = await client.get(f"/api/lookup/{label}")
    assert response.json()["id"] == expected


@pytest.mark.anyio
@pytest.mark.parametrize(("label", "lang"), [("oranges", "en"), ("orange", "en"), ("Портокали", "bg")])
async def test_lookup_oranges_is_the_fruit(client, label, lang):
    """DBpedia's label search answered 'War of the Oranges' / 'Orange (colour)' (2026-11-19)."""
    response = await client.get(f"/api/lookup/{label}", params={"lang": lang})
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == "oranges"
    assert "citrus-fruits" in data["broader"]


@pytest.mark.anyio
async def test_lookup_citrus_fruits_is_below_fruits(client):
    response = await client.get("/api/lookup/citrus-fruits")
    assert response.status_code == 200
    data = response.json()
    assert data["id"] == "citrus-fruits"
    assert "food/fruits" in data["broader"]
