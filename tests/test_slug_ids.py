"""Concept ids are slugs; a path prefix is used only to tell apart concepts that share a slug."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from tingbok.app import _slug_id

_WD = "https://www.wikidata.org/entity/"


def test_slug_is_last_segment() -> None:
    assert _slug_id("materials/substances/frying_oil", None) == "frying-oil"


def test_uri_bridging_into_vocabulary_wins() -> None:
    """A segment whose URI a vocabulary concept lists is that concept."""
    with patch.dict("tingbok.app._vocab_uri_index", {_WD + "Q1": "food/condiments"}):
        assert _slug_id("entity/whatever/sauces", _WD + "Q1") == "food/condiments"


def test_slug_matching_vocabulary_concept_under_same_root_is_that_concept() -> None:
    """food/…/condiments is the vocabulary's food/condiments."""
    assert _slug_id("food/condiments", None) == "food/condiments"


def test_slug_matching_vocabulary_concept_is_number_insensitive() -> None:
    assert _slug_id("food/seeds/nut", None) == "food/nuts"


def test_slug_colliding_with_concept_under_other_root_keeps_its_root() -> None:
    """A nut under tools is not hardware/nut, so it is spelled out as tools/nut."""
    assert _slug_id("tools/fasteners/nut", None) == "tools/nut"


@pytest.mark.anyio
async def test_resolve_broader_is_direct_parent_slug(client) -> None:
    """sunflower-oil's parent is cooking-oil (bridged by URI), not a path string."""
    from tests.test_app import _skos_hierarchy_mock, _skos_lookup_mock

    with (
        patch("tingbok.app.skos_service.lookup_concept", side_effect=_skos_lookup_mock),
        patch("tingbok.app.skos_service.build_hierarchy_paths", side_effect=_skos_hierarchy_mock),
        patch("tingbok.app.gpt_service.lookup_concept", return_value=None),
        patch("tingbok.app._lookup_off", return_value=(None, {})),
    ):
        response = await client.post("/api/vocabulary/resolve", json={"labels": ["sunflower-oil"], "lang": "en"})
    concepts = response.json()["concepts"]
    assert concepts["sunflower-oil"]["broader"] == ["cooking-oil"]
    assert not any("/" in b and b not in concepts for c in concepts.values() for b in c["broader"])


# --- review fixes ------------------------------------------------------------

import tingbok.app as app_module  # noqa: E402

_Q_OIL = _WD + "Q427457"


def _sources(per_source: dict[str, tuple[list[str], dict[str, str]]]):
    """A ``_fetch_one_skos_source`` fake: ``{source: (paths, uri_map)}``."""

    async def _fake(lookup_label: str, source: str, lang: str):
        if source not in per_source:
            return None, [], [], {}
        paths, uri_map = per_source[source]
        return {"uri": f"https://{source}.example.com/x", "prefLabel": lookup_label}, paths, [], uri_map

    return _fake


def _quiet():
    return (
        patch("tingbok.app.gpt_service.lookup_concept", return_value=None),
        patch("tingbok.app._lookup_off", return_value=(None, {})),
        patch("tingbok.app.skos_service.get_labels", return_value={}),
        patch("tingbok.app.skos_service.get_alt_labels", return_value={}),
        patch("tingbok.app.skos_service.get_description", return_value=None),
    )


async def _resolve(client, label: str, fake) -> dict:
    a, b, c, d, e = _quiet()
    with a, b, c, d, e, patch("tingbok.app._fetch_one_skos_source", side_effect=fake):
        response = await client.post("/api/vocabulary/resolve", json={"labels": [label], "lang": "en"})
    assert response.status_code == 200
    return response.json()


async def _lookup(client, label: str, fake, gpt=None) -> dict:
    a, b, c, d, e = _quiet()
    with a, b, c, d, e, patch("tingbok.app._fetch_one_skos_source", side_effect=fake):
        if gpt is not None:
            with (
                patch("tingbok.app.gpt_service.lookup_concept", return_value=gpt),
                patch("tingbok.app.gpt_service.get_labels", return_value={}),
            ):
                response = await client.get(f"/api/lookup/{label}")
        else:
            response = await client.get(f"/api/lookup/{label}")
    assert response.status_code == 200
    return response.json()


def _assert_closed(concepts: dict) -> None:
    """Every parent named in a resolve response is a concept in it, and nothing is its own parent."""
    for cid, concept in concepts.items():
        for parent in concept["broader"]:
            assert parent in concepts, f"{cid} -> {parent} has no concept"
            assert parent != cid


_WALNUT = {
    "agrovoc": (["food/plant_products/walnut_oil"], {}),
    "wikidata": (["entity/substance/oil/cooking_oil/walnut_oil"], {"entity/substance/oil/cooking_oil": _Q_OIL}),
}


@pytest.mark.anyio
async def test_resolve_keeps_a_non_root_path_cut_at_its_bridged_parent(client) -> None:
    """A Wikidata path ending in upper ontologies still gives its URI-bridged parent."""
    with patch.dict("tingbok.app._vocab_uri_index", {_Q_OIL: "food/condiments"}):
        data = await _resolve(client, "walnut-oil", _sources(_WALNUT))
    broader = data["concepts"]["walnut-oil"]["broader"]
    assert "food/condiments" in broader
    assert "plant-products" in broader
    _assert_closed(data["concepts"])


@pytest.mark.anyio
async def test_lookup_keeps_a_non_root_path_cut_at_its_bridged_parent(client) -> None:
    with patch.dict("tingbok.app._vocab_uri_index", {_Q_OIL: "food/condiments"}):
        data = await _lookup(client, "walnut-oil", _sources(_WALNUT))
    assert "food/condiments" in data["broader"]


@pytest.mark.anyio
async def test_resolve_does_not_stub_over_a_vocabulary_concept(client) -> None:
    """A path segment that is a vocabulary concept by slug comes with its vocabulary data."""
    data = await _resolve(client, "x-widget", _sources({"wikidata": (["food/condiments/oilz/x_widget"], {})}))
    concepts = data["concepts"]
    assert concepts["food/condiments"]["prefLabel"] == app_module.vocabulary["food/condiments"]["prefLabel"]
    assert concepts["oilz"]["broader"] == ["food/condiments"]
    _assert_closed(concepts)


@pytest.mark.anyio
async def test_resolve_never_makes_a_segment_its_own_parent(client) -> None:
    data = await _resolve(client, "x-kernel", _sources({"wikidata": (["food/nut/nuts/x_kernel"], {})}))
    _assert_closed(data["concepts"])
    assert data["concepts"]["x-kernel"]["broader"] == ["food/nuts"]


@pytest.mark.anyio
async def test_resolve_stubs_uri_less_and_gpt_segments(client) -> None:
    gpt = {
        "uri": "gpt:9",
        "prefLabel": "Widget",
        "source": "gpt",
        "broader": [],
        "path_parts": ["Home & Garden", "Kitchen & Dining", "Widget"],
    }
    a, b, c, d, e = _quiet()
    with (
        a,
        b,
        c,
        d,
        e,
        patch("tingbok.app._fetch_one_skos_source", side_effect=_sources({"wikidata": (["food/pastes/widget"], {})})),
    ):
        with patch("tingbok.app.gpt_service.lookup_concept", return_value=gpt):
            response = await client.post("/api/vocabulary/resolve", json={"labels": ["widget"], "lang": "en"})
    concepts = response.json()["concepts"]
    assert "kitchen-and-dining" in concepts
    assert "pastes" in concepts
    _assert_closed(concepts)


@pytest.mark.anyio
async def test_lookup_found_only_in_gpt_has_a_slug_id(client) -> None:
    gpt = {
        "uri": "gpt:9",
        "prefLabel": "Widgetq",
        "source": "gpt",
        "broader": [],
        "path_parts": ["Home & Garden", "Kitchen & Dining", "Widgetq"],
    }
    data = await _lookup(client, "widgetq", _sources({}), gpt=gpt)
    assert data["id"] == "widgetq"


@pytest.mark.anyio
async def test_lookup_whose_slug_is_a_vocabulary_concept_returns_that_concept(client) -> None:
    """A foreign label whose SKOS concept is 'hammer' is the vocabulary's hammer, not a SKOS copy."""
    data = await _lookup(client, "zhammerz", _sources({"wikidata": (["tools/hand_tools/hammer"], {})}))
    assert data["id"] == "hammer"
    assert data["broader"] == ["tools/hand"]
    assert "zhammerz" in [a for alts in data["altLabel"].values() for a in alts]


@pytest.mark.anyio
async def test_lookup_id_does_not_come_from_an_upper_ontology_path(client) -> None:
    data = await _lookup(client, "nut", _sources({"wikidata": (["entity/stuff/nut", "pets/stuff/nut"], {})}))
    assert not data["id"].startswith("entity")


@pytest.mark.anyio
async def test_lookup_adds_nearest_vocabulary_ancestor(client) -> None:
    """Lookup emits no stubs, so a concept under a source-only parent also names its vocabulary anchor."""
    data = await _lookup(client, "walnut-oil", _sources({"wikidata": (["food/condiments/foo_oils/walnut_oil"], {})}))
    assert "foo-oils" in data["broader"]
    assert "food/condiments" in data["broader"]


def test_organisms_is_not_an_inventory_root() -> None:
    assert "organisms" not in app_module._inventory_roots()


def test_slug_index_follows_a_same_length_vocabulary_edit() -> None:
    vocab = app_module.vocabulary
    saved = vocab.pop("hammer")
    vocab["sledgehammer-x"] = saved
    try:
        app_module._vocab_uri_index = app_module._build_vocab_uri_index(vocab)
        index = app_module._vocab_slug_index()
        assert "sledgehammer-x" in {c for ids in index.values() for c in ids}
        assert "hammer" not in {c for ids in index.values() for c in ids}
    finally:
        del vocab["sledgehammer-x"]
        vocab["hammer"] = saved
        app_module._vocab_uri_index = app_module._build_vocab_uri_index(vocab)


# --- non-English resolve: stub ids from English labels -------------------------

_Q_PLANT = _WD + "Q99000001"
_Q_FERMENTED = _WD + "Q99000002"
_Q_NOLABEL = _WD + "Q99000003"
_PLANT_PATH = "food/pflanzliche_lebensmittel_und_getränke/fermentierte_pflanzengetränke"
_PLANT_EN = {_Q_PLANT: {"en": "Plant-based foods and beverages"}, _Q_FERMENTED: {"en": "Fermented plant drinks"}}


def _upstream(labels_by_uri: dict[str, dict[str, str]], failing: frozenset[str] = frozenset()):
    """An ``_upstream_get_labels`` fake: the labels of *labels_by_uri* in the languages asked for; ``None`` (a
    transient failure) for a URI in *failing*."""
    from unittest.mock import MagicMock

    def _fake(uri: str, source: str, languages: list[str]) -> dict[str, str] | None:
        if uri in failing:
            return None
        labels = labels_by_uri.get(uri, {})
        return {lang: labels[lang] for lang in languages if lang in labels}

    return MagicMock(side_effect=_fake)


async def _resolve_lang(client, label, fake, lang: str, en_labels: dict[str, dict[str, str]], upstream=None):
    """``POST /api/vocabulary/resolve`` of *label* (or a list of labels) in *lang*.

    Segment labels go through the real ``get_labels`` and its cache (use the
    ``skos_cache_dir`` fixture), with upstream answering from *en_labels*
    unless an *upstream* fake is given.  Returns the concepts and that fake.
    """
    upstream = upstream or _upstream(en_labels)
    labels = [label] if isinstance(label, str) else label
    a, b, _, d, e = _quiet()
    with (
        a,
        b,
        d,
        e,
        patch("tingbok.services.skos._upstream_get_labels", upstream),
        patch("tingbok.app._fetch_one_skos_source", side_effect=fake),
    ):
        response = await client.post("/api/vocabulary/resolve", json={"labels": labels, "lang": lang})
    assert response.status_code == 200, response.text
    return response.json()["concepts"], upstream


def _fetched_uris(upstream) -> list[str]:
    return [c.args[0] for c in upstream.call_args_list]


@pytest.mark.anyio
async def test_resolve_german_path_prefix_stubs_get_english_ids(client, skos_cache_dir) -> None:
    """A ``lang=de`` resolve names the stubs for path prefixes from their English labels."""
    label = "Fermentierte Pflanzengetränke"
    fake = _sources({"wikidata": ([_PLANT_PATH], {_PLANT_PATH.rsplit("/", 1)[0]: _Q_PLANT, _PLANT_PATH: _Q_FERMENTED})})
    concepts, _ = await _resolve_lang(client, label, fake, "de", _PLANT_EN)
    assert not any("pflanzliche" in cid for cid in concepts), list(concepts)
    assert "plant-based-foods-and-beverages" in concepts, list(concepts)
    assert concepts[label]["broader"] == ["plant-based-foods-and-beverages"]
    assert concepts["plant-based-foods-and-beverages"]["source_uris"] == [_Q_PLANT]
    _assert_closed(concepts)


@pytest.mark.anyio
async def test_resolve_german_prefix_without_english_label_keeps_its_slug(client, skos_cache_dir) -> None:
    """A prefix no source has an English label for keeps the slug of its own segment."""
    path = "food/unbekanntes_zeug/fermentierte_pflanzengetränke"
    fake = _sources({"wikidata": ([path], {"food/unbekanntes_zeug": _Q_NOLABEL, path: _Q_FERMENTED})})
    concepts, _ = await _resolve_lang(client, "Fermentierte Pflanzengetränke", fake, "de", _PLANT_EN)
    assert concepts["Fermentierte Pflanzengetränke"]["broader"] == ["unbekanntes-zeug"]
    _assert_closed(concepts)


@pytest.mark.anyio
async def test_resolve_english_does_not_fetch_segment_labels(client, skos_cache_dir) -> None:
    """An English resolve already has English paths: no label lookups per segment."""
    path = "food/plant_based_foods/fermented_plant_drinks"
    fake = _sources({"wikidata": ([path], {"food/plant_based_foods": _Q_PLANT, path: _Q_FERMENTED})})
    concepts, upstream = await _resolve_lang(client, "fermented-plant-drinks", fake, "en", _PLANT_EN)
    assert concepts["fermented-plant-drinks"]["broader"] == ["plant-based-foods"]
    upstream.assert_not_called()


@pytest.mark.anyio
async def test_resolve_german_parent_repeating_leaf_is_not_broader(client, skos_cache_dir) -> None:
    """``food/zwirnseil/zwirnseil`` renamed to ``food/twinerope/twinerope`` must not make the concept its own child."""
    q_twine = _WD + "Q99000004"
    fake = _sources(
        {"wikidata": (["food/zwirnseil/zwirnseil"], {"food/zwirnseil": q_twine, "food/zwirnseil/zwirnseil": q_twine})}
    )
    concepts, _ = await _resolve_lang(client, "Zwirnseil", fake, "de", {q_twine: {"en": "Twinerope"}})
    assert "twinerope" not in concepts["Zwirnseil"]["broader"], concepts["Zwirnseil"]["broader"]
    assert not any("zwirnseil" in cid for cid in concepts if cid != "Zwirnseil"), list(concepts)


_PLANT_DE = "Fermentierte Pflanzengetränke"
_Q_FOOD_DE = _WD + "Q99000005"
_Q_OTHER = _WD + "Q99000006"


@pytest.mark.anyio
async def test_resolve_german_renamed_root_is_normalised_and_kept(client, skos_cache_dir) -> None:
    """A root renamed to its English label "Food" is the inventory root ``food``, so the path is kept."""
    path = "lebensmittel/pflanzliche_lebensmittel/fermentierte_pflanzengetränke"
    fake = _sources(
        {
            "wikidata": (
                [path, "misc/fermentierte_pflanzengetränke"],
                {"lebensmittel": _Q_FOOD_DE, "lebensmittel/pflanzliche_lebensmittel": _Q_PLANT, path: _Q_FERMENTED},
            )
        }
    )
    concepts, _ = await _resolve_lang(client, _PLANT_DE, fake, "de", {**_PLANT_EN, _Q_FOOD_DE: {"en": "Food"}})
    assert "plant-based-foods-and-beverages" in concepts[_PLANT_DE]["broader"], concepts[_PLANT_DE]["broader"]
    _assert_closed(concepts)


def test_english_segment_paths_normalises_like_hierarchy_paths() -> None:
    """English labels become path segments the way ``build_hierarchy_paths`` makes them."""
    paths, uri_map = app_module._english_segment_paths(
        ["lebensmittel/pflanzliche_lebensmittel"],
        {"lebensmittel": _Q_FOOD_DE, "lebensmittel/pflanzliche_lebensmittel": _Q_PLANT},
        {_Q_FOOD_DE: "Food", _Q_PLANT: "Plant-based foods and beverages"},
        {},
    )
    assert paths == ["food/plant_based_foods_and_beverages"]
    assert uri_map == {"food": _Q_FOOD_DE, "food/plant_based_foods_and_beverages": _Q_PLANT}


@pytest.mark.anyio
async def test_resolve_german_segment_label_fetch_failure_keeps_own_slug(client, skos_cache_dir) -> None:
    """A segment whose label fetch fails keeps its own spelling; the resolve still answers."""
    fake = _sources({"wikidata": ([_PLANT_PATH], {_PLANT_PATH.rsplit("/", 1)[0]: _Q_PLANT, _PLANT_PATH: _Q_FERMENTED})})
    upstream = _upstream(_PLANT_EN, failing=frozenset({_Q_PLANT}))
    concepts, _ = await _resolve_lang(client, _PLANT_DE, fake, "de", _PLANT_EN, upstream)
    assert concepts[_PLANT_DE]["broader"] == ["pflanzliche-lebensmittel-und-getränke"]
    _assert_closed(concepts)


@pytest.mark.anyio
async def test_resolve_german_segment_label_fetch_failure_uses_cached_labels(client, skos_cache_dir) -> None:
    """Labels a lookup already cached still name the segment while upstream is down."""
    from tingbok.services import skos as skos_module

    with patch("tingbok.services.skos._upstream_get_labels", _upstream(_PLANT_EN)):
        skos_module.get_labels(_Q_PLANT, app_module._DEFAULT_FETCH_LANGUAGES, "wikidata", skos_cache_dir)
    fake = _sources({"wikidata": ([_PLANT_PATH], {_PLANT_PATH.rsplit("/", 1)[0]: _Q_PLANT, _PLANT_PATH: _Q_FERMENTED})})
    upstream = _upstream(_PLANT_EN, failing=frozenset({_Q_PLANT}))
    concepts, _ = await _resolve_lang(client, _PLANT_DE, fake, "de", _PLANT_EN, upstream)
    assert concepts[_PLANT_DE]["broader"] == ["plant-based-foods-and-beverages"]


def _sources_by_label(per_label: dict[str, tuple[list[str], dict[str, str], list[str]]]):
    """A ``_fetch_one_skos_source`` fake answering per label: ``{label: (paths, uri_map, uris)}`` from wikidata."""

    async def _fake(lookup_label: str, source: str, lang: str):
        if source != "wikidata" or lookup_label not in per_label:
            return None, [], [], {}
        paths, uri_map, uris = per_label[lookup_label]
        return {"uri": uris[0] if uris else "", "prefLabel": lookup_label}, paths, uris, uri_map

    return _fake


@pytest.mark.anyio
async def test_resolve_german_batch_fetches_each_segment_uri_once(client, skos_cache_dir) -> None:
    """Labels in one request that share a parent URI fetch its labels once, not once per label."""
    other = "food/pflanzliche_lebensmittel_und_getränke/hafermilch"
    fake = _sources_by_label(
        {
            _PLANT_DE: ([_PLANT_PATH], {_PLANT_PATH.rsplit("/", 1)[0]: _Q_PLANT, _PLANT_PATH: _Q_FERMENTED}, []),
            "Hafermilch": ([other], {other.rsplit("/", 1)[0]: _Q_PLANT, other: _Q_OTHER}, []),
        }
    )
    upstream = _upstream(_PLANT_EN)
    with patch("tingbok.services.skos._save_to_cache", return_value=True):  # every fetch reaches upstream
        concepts, _ = await _resolve_lang(client, [_PLANT_DE, "Hafermilch"], fake, "de", _PLANT_EN, upstream)
    assert concepts[_PLANT_DE]["broader"] == ["plant-based-foods-and-beverages"]
    assert concepts["Hafermilch"]["broader"] == ["plant-based-foods-and-beverages"]
    assert _fetched_uris(upstream).count(_Q_PLANT) == 1, _fetched_uris(upstream)


@pytest.mark.anyio
async def test_resolve_german_fetches_segment_labels_concurrently(client, skos_cache_dir) -> None:
    """The segment labels of a request are fetched side by side, not one upstream round trip after another."""
    import threading

    barrier = threading.Barrier(2, timeout=3)
    en = {**_PLANT_EN, _Q_FOOD_DE: {"en": "Something else"}}
    plain = _upstream(en)

    def _meet(uri: str, source: str, languages: list[str]):
        if uri in (_Q_PLANT, _Q_FOOD_DE):
            try:
                barrier.wait()
            except threading.BrokenBarrierError:
                return None  # fetched alone: the other one never came
        return plain(uri, source, languages)

    from unittest.mock import MagicMock

    path = "food/pflanzliche_lebensmittel_und_getränke/fermentierte_pflanzengetränke"
    other = "food/irgendwas/fermentierte_pflanzengetränke"
    fake = _sources(
        {"wikidata": ([path, other], {path.rsplit("/", 1)[0]: _Q_PLANT, other.rsplit("/", 1)[0]: _Q_FOOD_DE})}
    )
    concepts, _ = await _resolve_lang(client, _PLANT_DE, fake, "de", en, MagicMock(side_effect=_meet))
    assert sorted(concepts[_PLANT_DE]["broader"]) == ["plant-based-foods-and-beverages", "something-else"]


@pytest.mark.anyio
async def test_resolve_german_vocabulary_segment_is_not_fetched(client, skos_cache_dir) -> None:
    """A segment whose URI is a vocabulary concept's is named after that concept, without a label fetch."""
    path = "lebensmittel/pflanzliche_lebensmittel/fermentierte_pflanzengetränke"
    fake = _sources(
        {
            "wikidata": (
                [path, "misc/fermentierte_pflanzengetränke"],
                {"lebensmittel": _Q_FOOD_DE, "lebensmittel/pflanzliche_lebensmittel": _Q_PLANT},
            )
        }
    )
    with patch.dict("tingbok.app._vocab_uri_index", {_Q_FOOD_DE: "food"}):
        concepts, upstream = await _resolve_lang(client, _PLANT_DE, fake, "de", _PLANT_EN)
    assert _Q_FOOD_DE not in _fetched_uris(upstream)
    # the root is "food" now, an inventory root: the path is kept
    assert "plant-based-foods-and-beverages" in concepts[_PLANT_DE]["broader"], concepts[_PLANT_DE]["broader"]


@pytest.mark.anyio
async def test_resolve_german_same_english_label_keeps_the_bridging_uri(client, skos_cache_dir) -> None:
    """Two segment URIs renamed to one English label: the one that is a sibling in the batch wins."""
    q_bev = _WD + "Q99000007"
    q_drinks = _WD + "Q99000008"
    p1 = "food/trinkbares/fermentierte_pflanzengetränke"
    p2 = "food/trinkzeug/fermentierte_pflanzengetränke"
    fake = _sources_by_label(
        {
            "Trinkzeug": (["food/trinkzeug"], {"food/trinkzeug": q_drinks}, [q_drinks]),
            _PLANT_DE: ([p1, p2], {"food/trinkbares": q_bev, "food/trinkzeug": q_drinks}, []),
        }
    )
    en = {q_bev: {"en": "Drinkables"}, q_drinks: {"en": "Drinkables"}}
    concepts, _ = await _resolve_lang(client, ["Trinkzeug", _PLANT_DE], fake, "de", en)
    assert concepts[_PLANT_DE]["broader"] == ["Trinkzeug"], concepts[_PLANT_DE]["broader"]
    _assert_closed(concepts)
