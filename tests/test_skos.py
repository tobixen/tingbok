"""Tests for SKOS router endpoints and service layer."""

import json
import time
from pathlib import Path
from unittest.mock import patch

import pytest

from tingbok.services.skos import (
    _HIERARCHY_DEAD_ENDS,
    AGROVOC_ROOT_MAPPING,
    UpstreamError,
    _add_to_not_found_cache,
    _find_oldest_cache_entry,
    _get_cache_path,
    _infer_cache_key,
    _is_in_not_found_cache,
    _load_from_cache,
    _refresh_entry,
    _save_to_cache,
    build_hierarchy_paths,
    cache_stats,
    get_description,
    get_labels,
    get_labels_batch,
    lookup_concept,
    uri_to_source,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _write_concept_cache(cache_dir: Path, label: str, lang: str, source: str, concept: dict) -> None:
    """Write a concept cache file in the format expected by the service."""
    cache_key = f"concept:{source}:{lang}:{label.lower()}"
    cache_path = _get_cache_path(cache_dir, cache_key)
    data = {**concept, "_cached_at": time.time()}
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    with open(cache_path, "w", encoding="utf-8") as f:
        json.dump(data, f)


def _write_labels_cache(cache_dir: Path, uri: str, source: str, labels: dict[str, str]) -> None:
    """Write a labels cache file in the format expected by the service."""
    import hashlib

    uri_hash = hashlib.md5(uri.encode()).hexdigest()[:16]  # noqa: S324
    cache_key = f"labels:{source}:{uri_hash}"
    cache_path = _get_cache_path(cache_dir, cache_key)
    data = {"uri": uri, "source": source, "labels": labels, "_cached_at": time.time()}
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    with open(cache_path, "w", encoding="utf-8") as f:
        json.dump(data, f)


# ---------------------------------------------------------------------------
# Unit tests for cache utility functions
# ---------------------------------------------------------------------------


def test_cache_path_is_deterministic(tmp_path: Path) -> None:
    """Same key always produces same cache path."""
    p1 = _get_cache_path(tmp_path, "concept:agrovoc:en:potatoes")
    p2 = _get_cache_path(tmp_path, "concept:agrovoc:en:potatoes")
    assert p1 == p2


def test_cache_path_differs_by_key(tmp_path: Path) -> None:
    p1 = _get_cache_path(tmp_path, "concept:agrovoc:en:potatoes")
    p2 = _get_cache_path(tmp_path, "concept:agrovoc:en:carrots")
    assert p1 != p2


def test_save_and_load_cache(tmp_path: Path) -> None:
    cache_path = tmp_path / "test.json"
    _save_to_cache(cache_path, {"uri": "http://example.org/potato", "prefLabel": "potato"})
    data = _load_from_cache(cache_path)
    assert data is not None
    assert data["uri"] == "http://example.org/potato"
    assert "_cached_at" in data


def test_load_cache_returns_none_for_missing_file(tmp_path: Path) -> None:
    result = _load_from_cache(tmp_path / "nonexistent.json")
    assert result is None


def test_load_cache_returns_stale_data(tmp_path: Path) -> None:
    """TTL is no longer enforced — stale entries are served; freshness is the refresh loop's job."""
    cache_path = tmp_path / "old.json"
    data = {"uri": "http://example.org/potato", "_cached_at": time.time() - 999999}
    with open(cache_path, "w") as f:
        json.dump(data, f)
    result = _load_from_cache(cache_path, ttl=3600)
    assert result is not None
    assert result["uri"] == "http://example.org/potato"


def test_load_cache_stamps_last_accessed(tmp_path: Path) -> None:
    cache_path = tmp_path / "test.json"
    _save_to_cache(cache_path, {"uri": "http://example.org/potato"})
    before = time.time()
    _load_from_cache(cache_path)
    with open(cache_path) as f:
        stored = json.load(f)
    assert "_last_accessed" in stored, "_load_from_cache should stamp _last_accessed on hit"
    assert stored["_last_accessed"] >= before


def test_save_to_cache_preserves_last_accessed(tmp_path: Path) -> None:
    """A refresh (re-save) with an explicit last_accessed preserves the original access time."""
    cache_path = tmp_path / "test.json"
    original_accessed = time.time() - 86400  # pretend accessed yesterday
    _save_to_cache(cache_path, {"uri": "http://example.org/potato"}, last_accessed=original_accessed)
    with open(cache_path) as f:
        stored = json.load(f)
    assert stored.get("_last_accessed") == original_accessed


def test_find_oldest_cache_entry_returns_oldest(tmp_path: Path) -> None:
    """_find_oldest_cache_entry returns the path with the smallest _cached_at timestamp."""
    old = tmp_path / "old.json"
    recent = tmp_path / "recent.json"
    t_old = time.time() - 50 * 86400
    t_new = time.time() - 5 * 86400
    _save_to_cache(old, {"uri": "http://example.org/old"}, cache_key="concept:wikidata:en:old")
    # Force the _cached_at to the desired old value by rewriting the file
    with open(old) as f:
        d = json.load(f)
    d["_cached_at"] = t_old
    with open(old, "w") as f:
        json.dump(d, f)

    _save_to_cache(recent, {"uri": "http://example.org/new"}, cache_key="concept:wikidata:en:new")
    with open(recent) as f:
        d = json.load(f)
    d["_cached_at"] = t_new
    with open(recent, "w") as f:
        json.dump(d, f)

    result = _find_oldest_cache_entry(tmp_path)
    assert result is not None
    path, ts = result
    assert path == old
    assert abs(ts - t_old) < 1


def test_find_oldest_cache_entry_empty_dir(tmp_path: Path) -> None:
    assert _find_oldest_cache_entry(tmp_path) is None


def test_find_oldest_uses_cached_at_not_last_accessed(tmp_path: Path) -> None:
    """_find_oldest_cache_entry must sort by _cached_at, not _last_accessed.

    Regression: the original implementation sorted by _last_accessed, which caused
    _refresh_entry to permanently pick the same entry (because _last_accessed is
    preserved across refreshes while _cached_at is updated).
    """
    # Entry A: cached long ago, but accessed recently by a user
    entry_a = tmp_path / "a.json"
    entry_a.write_text(
        json.dumps(
            {
                "_cache_key": "concept:wikidata:en:a",
                "_cached_at": time.time() - 60 * 86400,  # 60 days old — should be picked
                "_last_accessed": time.time() - 1 * 86400,  # accessed 1 day ago
            }
        )
    )
    # Entry B: cached recently, but not accessed by a user for a long time
    entry_b = tmp_path / "b.json"
    entry_b.write_text(
        json.dumps(
            {
                "_cache_key": "concept:wikidata:en:b",
                "_cached_at": time.time() - 1 * 86400,  # 1 day old
                "_last_accessed": time.time() - 60 * 86400,  # not accessed for 60 days
            }
        )
    )

    result = _find_oldest_cache_entry(tmp_path)
    assert result is not None
    path, ts = result
    assert path == entry_a, (
        "_find_oldest_cache_entry must pick the entry with the oldest _cached_at, not the oldest _last_accessed"
    )


def test_find_oldest_after_refresh_picks_different_entry(tmp_path: Path) -> None:
    """After refreshing an entry, _find_oldest_cache_entry must NOT return the same entry.

    Regression: _refresh_entry preserves _last_accessed; if the function sorts by
    _last_accessed the refreshed entry is still 'oldest' and gets picked every iteration,
    meaning the loop never advances to other entries.
    """
    t_old = time.time() - 50 * 86400

    # Two entries, both old by _cached_at
    entry_a = tmp_path / "a.json"
    entry_a.write_text(
        json.dumps({"_cache_key": "concept:wikidata:en:a", "_cached_at": t_old, "_last_accessed": t_old})
    )
    entry_b = tmp_path / "b.json"
    entry_b.write_text(
        json.dumps({"_cache_key": "concept:wikidata:en:b", "_cached_at": t_old - 1, "_last_accessed": t_old - 1})
    )

    first = _find_oldest_cache_entry(tmp_path)
    assert first is not None
    first_path, _ = first

    # Simulate what _refresh_entry does: update _cached_at to now, preserve _last_accessed
    with open(first_path) as f:
        d = json.load(f)
    old_last_accessed = d.get("_last_accessed")
    d["_cached_at"] = time.time()  # refreshed — brand new
    if old_last_accessed is not None:
        d["_last_accessed"] = old_last_accessed  # preserved
    with open(first_path, "w") as f:
        json.dump(d, f)

    second = _find_oldest_cache_entry(tmp_path)
    assert second is not None
    second_path, _ = second
    assert second_path != first_path, (
        "After refreshing an entry its _cached_at is updated to now; "
        "_find_oldest_cache_entry must pick a different (still-stale) entry next"
    )


def test_find_oldest_cache_entry_skips_non_refreshable_entries(tmp_path: Path) -> None:
    """Entries that cannot be refreshed (e.g. OFF concept caches with off: URIs) must be skipped.

    Without this, a non-refreshable entry that is older than max_age would cause the
    cache_refresh_loop to spin in a tight loop, since _refresh_entry returns False and
    _find_oldest_cache_entry keeps returning the same un-refreshable entry.
    """
    # Entry WITHOUT _cache_key and non-HTTP URI — simulates an OFF concept cache file
    no_key = tmp_path / "off_en_food_1234567890abcdef.json"
    no_key.write_text(json.dumps({"uri": "off:en:food", "_cached_at": 1.0}))  # very old

    # Entry WITH _cache_key — a normal refreshable SKOS entry (recent)
    t_recent = time.time() - 86400
    _save_to_cache(
        tmp_path / "with_key.json",
        {"uri": "http://example.org/food"},
        last_accessed=t_recent,
        cache_key="concept:wikidata:en:food",
    )

    result = _find_oldest_cache_entry(tmp_path)
    assert result is not None
    path, _ = result
    assert path != no_key, "_find_oldest_cache_entry must skip non-refreshable entries"


def test_find_oldest_includes_legacy_http_entries(tmp_path: Path) -> None:
    """Legacy entries (no _cache_key) with an inferable key should be included in the scan.

    This covers the real-world case where cache files were written before _cache_key was
    added: they have proper HTTP URIs, all the data needed to refresh is present, and
    _infer_cache_key can reconstruct the key from the filename.
    """
    key = "concept:agrovoc:en:lentils"
    cache_path = _get_cache_path(tmp_path, key)
    t_old = time.time() - 55 * 86400
    # Write without _cache_key — simulates a legacy entry
    legacy = {"uri": "http://aims.fao.org/agrovoc/c_4260", "source": "agrovoc", "_cached_at": t_old}
    with open(cache_path, "w") as f:
        json.dump(legacy, f)

    result = _find_oldest_cache_entry(tmp_path)
    assert result is not None
    path, ts = result
    assert path == cache_path, "Legacy HTTP entry with inferable key must be included"
    assert abs(ts - t_old) < 1


def test_infer_cache_key_concept(tmp_path: Path) -> None:
    """_infer_cache_key reconstructs the key for a legacy concept entry."""
    key = "concept:agrovoc:en:lentils"
    cache_path = _get_cache_path(tmp_path, key)
    data = {"uri": "http://aims.fao.org/agrovoc/c_4260", "source": "agrovoc", "_cached_at": 1.0}
    with open(cache_path, "w") as f:
        json.dump(data, f)

    assert _infer_cache_key(cache_path, data) == key


def test_infer_cache_key_labels(tmp_path: Path) -> None:
    """_infer_cache_key reconstructs the key for a legacy labels entry."""
    import hashlib

    uri = "http://aims.fao.org/agrovoc/c_4260"
    source = "agrovoc"
    uri_hash = hashlib.md5(uri.encode()).hexdigest()[:16]  # noqa: S324
    key = f"labels:{source}:{uri_hash}"
    cache_path = _get_cache_path(tmp_path, key)
    data = {"uri": uri, "source": source, "labels": {"en": "Lentil"}, "_cached_at": 1.0}
    with open(cache_path, "w") as f:
        json.dump(data, f)

    assert _infer_cache_key(cache_path, data) == key


def test_infer_cache_key_off_returns_none(tmp_path: Path) -> None:
    """_infer_cache_key returns None for non-HTTP entries (e.g. OFF concepts)."""
    cache_file = tmp_path / "off_en_food_1234567890abcdef.json"
    data = {"uri": "off:en:food", "_cached_at": 1.0}
    with open(cache_file, "w") as f:
        json.dump(data, f)

    assert _infer_cache_key(cache_file, data) is None


def test_refresh_entry_legacy_concept(tmp_path: Path) -> None:
    """_refresh_entry can refresh a legacy concept entry that lacks _cache_key."""
    key = "concept:agrovoc:en:lentils"
    cache_path = _get_cache_path(tmp_path, key)
    t_old = time.time() - 55 * 86400
    legacy_data = {
        "uri": "http://aims.fao.org/agrovoc/c_4260",
        "source": "agrovoc",
        "prefLabel": "Lentil",
        "_cached_at": t_old,
    }
    with open(cache_path, "w") as f:
        json.dump(legacy_data, f)

    refreshed = {
        "uri": "http://aims.fao.org/agrovoc/c_4260",
        "prefLabel": "Lentil",
        "source": "agrovoc",
        "broader": [],
    }
    with patch("tingbok.services.skos._upstream_lookup", return_value=(refreshed, False)):
        result = _refresh_entry(cache_path, tmp_path)

    assert result is True
    with open(cache_path) as f:
        saved = json.load(f)
    assert saved.get("_cache_key") == key, "_refresh_entry must backfill _cache_key for legacy entries"


def test_not_found_cache_add_and_check(tmp_path: Path) -> None:
    key = "concept:agrovoc:en:xyzzy"
    assert not _is_in_not_found_cache(tmp_path, key)
    _add_to_not_found_cache(tmp_path, key)
    assert _is_in_not_found_cache(tmp_path, key)


def test_not_found_cache_respects_ttl(tmp_path: Path) -> None:
    key = "concept:agrovoc:en:xyzzy"
    nf_path = tmp_path / "_not_found.json"
    old_entry = {"entries": {key: {"cached_at": time.time() - 999999}}}
    with open(nf_path, "w") as f:
        json.dump(old_entry, f)
    assert not _is_in_not_found_cache(tmp_path, key, ttl=3600)


def test_lookup_concept_cache_hit(tmp_path: Path) -> None:
    """lookup_concept returns cached data without hitting upstream."""
    concept = {
        "uri": "http://aims.fao.org/aos/agrovoc/c_13551",
        "prefLabel": "potatoes",
        "source": "agrovoc",
        "broader": [{"uri": "http://aims.fao.org/aos/agrovoc/c_8079", "label": "vegetables"}],
    }
    _write_concept_cache(tmp_path, "potatoes", "en", "agrovoc", concept)

    with patch("tingbok.services.skos._upstream_lookup") as mock_upstream:
        result = lookup_concept("potatoes", "en", "agrovoc", tmp_path)

    mock_upstream.assert_not_called()
    assert result is not None
    assert result["uri"] == "http://aims.fao.org/aos/agrovoc/c_13551"
    assert result["prefLabel"] == "potatoes"


def test_lookup_concept_not_found_cache(tmp_path: Path) -> None:
    """lookup_concept returns None immediately for cached not-found entries."""
    cache_key = "concept:agrovoc:en:xyzzy"
    _add_to_not_found_cache(tmp_path, cache_key)

    with patch("tingbok.services.skos._upstream_lookup") as mock_upstream:
        result = lookup_concept("xyzzy", "en", "agrovoc", tmp_path)

    mock_upstream.assert_not_called()
    assert result is None


def test_lookup_concept_cache_miss_upstream_found(tmp_path: Path) -> None:
    """Cache miss triggers upstream, result is cached."""
    upstream_concept = {
        "uri": "http://aims.fao.org/aos/agrovoc/c_13551",
        "prefLabel": "potatoes",
        "source": "agrovoc",
        "broader": [],
    }

    with patch("tingbok.services.skos._upstream_lookup", return_value=(upstream_concept, False)):
        result = lookup_concept("potatoes", "en", "agrovoc", tmp_path)

    assert result is not None
    assert result["uri"] == "http://aims.fao.org/aos/agrovoc/c_13551"

    # Verify it was saved to cache
    cache_key = "concept:agrovoc:en:potatoes"
    cache_path = _get_cache_path(tmp_path, cache_key)
    assert cache_path.exists()


def test_lookup_concept_cache_miss_upstream_not_found(tmp_path: Path) -> None:
    """Cache miss with upstream returning None adds to not-found cache."""
    with patch("tingbok.services.skos._upstream_lookup", return_value=(None, False)):
        result = lookup_concept("xyzzy", "en", "agrovoc", tmp_path)

    assert result is None
    assert _is_in_not_found_cache(tmp_path, "concept:agrovoc:en:xyzzy")


def test_lookup_concept_query_failed_raises_upstream_error(tmp_path: Path) -> None:
    """When upstream query fails transiently, UpstreamError is raised.

    The failure IS cached with a short TTL so repeated calls within that
    window skip the upstream and return None quickly.
    """
    with patch("tingbok.services.skos._upstream_lookup", return_value=(None, True)):
        with pytest.raises(UpstreamError):
            lookup_concept("potato", "en", "agrovoc", tmp_path)

    # Transient failure cached with short TTL — subsequent call returns None without retrying
    assert _is_in_not_found_cache(tmp_path, "concept:agrovoc:en:potato")

    with patch("tingbok.services.skos._upstream_lookup") as mock_upstream:
        result = lookup_concept("potato", "en", "agrovoc", tmp_path)
    assert result is None
    mock_upstream.assert_not_called()


def test_lookup_concept_transient_failure_retried_after_ttl(tmp_path: Path) -> None:
    """Transient not-found entries expire after TRANSIENT_TTL_SECONDS, not the full 60-day TTL."""
    from tingbok.services.skos import TRANSIENT_TTL_SECONDS

    with patch("tingbok.services.skos._upstream_lookup", return_value=(None, True)):
        with pytest.raises(UpstreamError):
            lookup_concept("spanner", "en", "dbpedia", tmp_path)

    # Simulate the transient TTL having expired
    with patch("tingbok.services.skos.time") as mock_time:
        mock_time.time.return_value = time.time() + TRANSIENT_TTL_SECONDS + 1
        assert not _is_in_not_found_cache(tmp_path, "concept:dbpedia:en:spanner")


# ---------------------------------------------------------------------------
# Unit tests for hierarchy building
# ---------------------------------------------------------------------------


def test_hierarchy_not_found(tmp_path: Path) -> None:
    """Returns empty paths and found=False when concept not in cache and upstream fails."""
    with patch("tingbok.services.skos.lookup_concept", return_value=None):
        paths, found, uri_map = build_hierarchy_paths("xyzzy", "en", "agrovoc", tmp_path)
    assert paths == []
    assert found is False
    assert uri_map == {}


def test_hierarchy_root_concept(tmp_path: Path) -> None:
    """A concept with no broader becomes a single-element path."""
    concept = {
        "uri": "http://aims.fao.org/aos/agrovoc/c_001",
        "prefLabel": "food",
        "source": "agrovoc",
        "broader": [],
    }
    _write_concept_cache(tmp_path, "food", "en", "agrovoc", concept)

    paths, found, uri_map = build_hierarchy_paths("food", "en", "agrovoc", tmp_path)
    assert found is True
    assert paths == ["food"]
    assert "food" in uri_map


def test_hierarchy_one_level(tmp_path: Path) -> None:
    """A concept one level below a root produces a two-part path."""
    root = {
        "uri": "http://aims.fao.org/aos/agrovoc/c_001",
        "prefLabel": "food",
        "source": "agrovoc",
        "broader": [],
    }
    child = {
        "uri": "http://aims.fao.org/aos/agrovoc/c_002",
        "prefLabel": "vegetables",
        "source": "agrovoc",
        "broader": [{"uri": "http://aims.fao.org/aos/agrovoc/c_001", "label": "food"}],
    }
    _write_concept_cache(tmp_path, "food", "en", "agrovoc", root)
    _write_concept_cache(tmp_path, "vegetables", "en", "agrovoc", child)

    paths, found, uri_map = build_hierarchy_paths("vegetables", "en", "agrovoc", tmp_path)
    assert found is True
    assert "food/vegetables" in paths
    assert "food/vegetables" in uri_map
    assert uri_map["food/vegetables"] == "http://aims.fao.org/aos/agrovoc/c_002"


def test_hierarchy_two_levels(tmp_path: Path) -> None:
    """A concept two levels deep produces the correct three-part path."""
    root = {"uri": "http://x/root", "prefLabel": "food", "source": "agrovoc", "broader": []}
    mid = {
        "uri": "http://x/mid",
        "prefLabel": "vegetables",
        "source": "agrovoc",
        "broader": [{"uri": "http://x/root", "label": "food"}],
    }
    leaf = {
        "uri": "http://x/leaf",
        "prefLabel": "potatoes",
        "source": "agrovoc",
        "broader": [{"uri": "http://x/mid", "label": "vegetables"}],
    }
    for label, concept in [("food", root), ("vegetables", mid), ("potatoes", leaf)]:
        _write_concept_cache(tmp_path, label, "en", "agrovoc", concept)

    paths, found, uri_map = build_hierarchy_paths("potatoes", "en", "agrovoc", tmp_path)
    assert found is True
    assert "food/vegetables/potatoes" in paths
    assert uri_map["food/vegetables/potatoes"] == "http://x/leaf"


def test_hierarchy_root_mapping_spares_the_looked_up_root(tmp_path: Path) -> None:
    """A mapped root looked up itself keeps its name: "product" is no food.

    AGROVOC's "products" is a top concept mapped to "food" so that what hangs
    from it lands under food; looked up on its own (``/api/lookup/Product``
    finds it as the plural), mapping it made the answer the food concept.
    """
    root = {"uri": "http://x/products", "prefLabel": "products", "source": "agrovoc", "broader": []}
    _write_concept_cache(tmp_path, "products", "en", "agrovoc", root)

    paths, found, uri_map = build_hierarchy_paths("products", "en", "agrovoc", tmp_path)
    assert found is True
    assert paths == ["products"]
    assert uri_map == {"products": "http://x/products"}


def test_hierarchy_root_mapping(tmp_path: Path) -> None:
    """AGROVOC verbose roots are mapped to concise ones (e.g., 'plant products' → 'food')."""
    root = {
        "uri": "http://x/plant_products",
        "prefLabel": "Plant products",
        "source": "agrovoc",
        "broader": [],
    }
    child = {
        "uri": "http://x/vegetables",
        "prefLabel": "Vegetables",
        "source": "agrovoc",
        "broader": [{"uri": "http://x/plant_products", "label": "Plant products"}],
    }
    _write_concept_cache(tmp_path, "plant products", "en", "agrovoc", root)
    _write_concept_cache(tmp_path, "vegetables", "en", "agrovoc", child)

    paths, found, uri_map = build_hierarchy_paths("vegetables", "en", "agrovoc", tmp_path)
    assert found is True
    # "plant products" is mapped to "food"
    assert any(p.startswith("food/") for p in paths)
    assert all(not p.startswith("plant_products/") for p in paths)


def test_hierarchy_multiple_broader_produces_multiple_paths(tmp_path: Path) -> None:
    """A concept with two broader concepts produces two hierarchy paths."""
    root_a = {"uri": "http://x/a", "prefLabel": "food", "source": "agrovoc", "broader": []}
    root_b = {"uri": "http://x/b", "prefLabel": "nutrition", "source": "agrovoc", "broader": []}
    leaf = {
        "uri": "http://x/leaf",
        "prefLabel": "potatoes",
        "source": "agrovoc",
        "broader": [
            {"uri": "http://x/a", "label": "food"},
            {"uri": "http://x/b", "label": "nutrition"},
        ],
    }
    _write_concept_cache(tmp_path, "food", "en", "agrovoc", root_a)
    _write_concept_cache(tmp_path, "nutrition", "en", "agrovoc", root_b)
    _write_concept_cache(tmp_path, "potatoes", "en", "agrovoc", leaf)

    paths, found, uri_map = build_hierarchy_paths("potatoes", "en", "agrovoc", tmp_path)
    assert found is True
    assert len(paths) == 2
    assert "food/potatoes" in paths
    assert "nutrition/potatoes" in paths


def test_hierarchy_cycle_detection(tmp_path: Path) -> None:
    """Cycles in the broader graph are detected and don't loop forever."""
    # A → B → A (cycle)
    concept_a = {
        "uri": "http://x/a",
        "prefLabel": "alpha",
        "source": "agrovoc",
        "broader": [{"uri": "http://x/b", "label": "beta"}],
    }
    concept_b = {
        "uri": "http://x/b",
        "prefLabel": "beta",
        "source": "agrovoc",
        "broader": [{"uri": "http://x/a", "label": "alpha"}],
    }
    _write_concept_cache(tmp_path, "alpha", "en", "agrovoc", concept_a)
    _write_concept_cache(tmp_path, "beta", "en", "agrovoc", concept_b)

    # Should return without infinite looping
    paths, found, uri_map = build_hierarchy_paths("alpha", "en", "agrovoc", tmp_path)
    # Cycle terminates; may or may not produce paths but must not hang
    assert isinstance(paths, list)


def test_hierarchy_label_normalisation(tmp_path: Path) -> None:
    """Spaces and hyphens are replaced with underscores in path segments."""
    root = {"uri": "http://x/r", "prefLabel": "root vegetables", "source": "agrovoc", "broader": []}
    _write_concept_cache(tmp_path, "root vegetables", "en", "agrovoc", root)

    paths, found, uri_map = build_hierarchy_paths("root vegetables", "en", "agrovoc", tmp_path)
    assert found is True
    assert "root_vegetables" in paths[0]


def test_hierarchy_dead_end_broader_discards_branch(tmp_path: Path) -> None:
    """A broader concept matching _HIERARCHY_DEAD_ENDS silently discards that branch."""
    # "cushion" has a broader of "property" (a dead-end) — the branch should be dropped
    cushion = {
        "uri": "http://dbpedia.org/resource/Cushion",
        "prefLabel": "Cushion",
        "source": "dbpedia",
        "broader": [{"uri": "http://dbpedia.org/resource/Property", "label": "property"}],
    }
    _write_concept_cache(tmp_path, "cushion", "en", "dbpedia", cushion)

    paths, found, uri_map = build_hierarchy_paths("cushion", "en", "dbpedia", tmp_path)
    # found=True because cushion itself was found; but no complete path emitted via "property"
    assert found is True
    assert not any("property" in p for p in paths)


@pytest.mark.parametrize(
    "dead_end_label",
    [
        # BFO (Basic Formal Ontology) and Wikidata top-level ontology terms
        "entity",
        "abstract entity",
        "object",
        "individual item",
        "concrete object",
        "physical object",
        "perceptible physical object",
        "material entity",
        "independent continuant",
        "continuant",
        # Linguistics terms — wrong domain due to Wikidata label collision:
        # Wikidata Q103940464 "continuant" is phonological (continuant consonant),
        # not the BFO continuant, so it has broader "phone" → "linguistic unit" etc.
        "phone",
        "linguistic unit",
        "emic unit",
        "constituent",
        # Generic/structural terms too abstract for any product taxonomy
        "part",
        "component",
        "substance",
        "material",
        # Physics / chemistry meta-terms
        "matter",
        "common matter",
        "baryonic matter",
        "ordinary matter",
        "chemical entity",
        "chemical substance",
        # Measurement / mathematical meta-terms
        "unit",
        "unit of measurement",
        "measure",
        "time interval",
        "interval",
        "domain",
        # Other abstract result/output chains that dead-end at "entity"
        "result",
        "output",
        "natural object",
        "natural physical object",
        "natural material",
        "biological material",
        "organic matter",
        "biodegradable material",
        # Wikidata upper-ontology classes that surfaced once the ones above them were cut
        "corporate body",
        "organization",
        "governing body",
        "endurant (dolce)",
        "physical endurant",
        "integral entity",
        "unitary integral entity",
        "physical object with unity",
        "non agentive physical object",
        "inanimate object",
        "geological body",
        "geological structure",
        "stratigraphic unit",
        "lithostratigraphic unit",
        "group",
        "group of physical objects",
        "group of living things",
        "group of persons",
        "group of humans",
        "group of beings",
        "group or class of living things",
        "group or class of people",
        "group or class of humans",
        "persistent entity",
        "narrative scope",
        "physical entity",
        "system",
        "social system",
        "complex system",
        "work",
        "intellectual work",
        "creative work",
        "recreative work",
        "collection",
        "object aggregate",
    ],
)
def test_hierarchy_dead_end_abstract_wikidata_terms(tmp_path: Path, dead_end_label: str) -> None:
    """BFO, linguistics, and other abstract Wikidata ontology terms must be dead-ends.

    These labels appear as broader concepts when Wikidata/DBpedia ontology chains are
    traversed from concrete food/product concepts.  None of them are useful in a product
    taxonomy and some (e.g. 'continuant', 'phone') are the result of Wikidata label
    collisions between unrelated concepts.
    """
    concept = {
        "uri": "http://www.wikidata.org/entity/Q_test",
        "prefLabel": "test food product",
        "source": "wikidata",
        "broader": [{"uri": "http://www.wikidata.org/entity/Q_dead", "label": dead_end_label}],
    }
    _write_concept_cache(tmp_path, "test food product", "en", "wikidata", concept)

    paths, found, uri_map = build_hierarchy_paths("test food product", "en", "wikidata", tmp_path)
    assert found is True
    assert not any(dead_end_label.replace(" ", "_") in p for p in paths), (
        f"Dead-end label '{dead_end_label}' leaked into broader paths: {paths}"
    )


def test_no_dead_end_hides_an_agrovoc_root_mapping() -> None:
    """A dead end is cut before the walk gets to the mapping, which could then never apply."""
    assert not set(AGROVOC_ROOT_MAPPING) & _HIERARCHY_DEAD_ENDS


def test_hierarchy_continuant_phone_linguistic_unit_chain_blocked(tmp_path: Path) -> None:
    """Regression: the Wikidata 'continuant' label-collision chain must be fully blocked.

    Wikidata Q103940464 is labelled 'continuant' but represents a *phonological* concept
    (a type of consonant), not the BFO continuant.  Its broader is 'phone' → 'linguistic unit'
    → 'unit' etc.  This chain leaked into food/oil broader paths.  All of these must be
    dead-ends so that a food concept with broader 'independent continuant' → 'continuant'
    never surfaces phone/linguistic_unit in its hierarchy paths.
    """
    # Reproduce the exact Wikidata chain from the production cache:
    # cooking_oil → ingredient → component → material entity → independent continuant
    #   → continuant (phonological) → phone → linguistic unit → unit → ...
    for label, broader_label in [
        ("independent continuant", "continuant"),
        ("continuant", "phone"),
        ("phone", "linguistic unit"),
        ("linguistic unit", "unit"),
        ("unit", "abstract entity"),
        ("abstract entity", "entity"),
    ]:
        _write_concept_cache(
            tmp_path,
            label,
            "en",
            "wikidata",
            {
                "uri": f"http://www.wikidata.org/entity/Q_{label.replace(' ', '_')}",
                "prefLabel": label,
                "source": "wikidata",
                "broader": [{"uri": "http://www.wikidata.org/entity/Q_x", "label": broader_label}],
            },
        )

    food_ingredient = {
        "uri": "http://www.wikidata.org/entity/Q_food_ingredient",
        "prefLabel": "food ingredient",
        "source": "wikidata",
        "broader": [{"uri": "http://www.wikidata.org/entity/Q_x", "label": "independent continuant"}],
    }
    _write_concept_cache(tmp_path, "food ingredient", "en", "wikidata", food_ingredient)

    paths, found, _ = build_hierarchy_paths("food ingredient", "en", "wikidata", tmp_path)
    assert found is True
    for bad in ("phone", "linguistic_unit", "emic_unit", "continuant", "independent_continuant"):
        assert not any(bad in p for p in paths), f"'{bad}' leaked into paths: {paths}"


# ---------------------------------------------------------------------------
# Unit tests for batch label fetching
# ---------------------------------------------------------------------------


def test_get_labels_batch_all_cached(tmp_path: Path) -> None:
    """All URIs served from cache without upstream calls."""
    uri1 = "http://aims.fao.org/aos/agrovoc/c_1"
    uri2 = "http://aims.fao.org/aos/agrovoc/c_2"
    _write_labels_cache(tmp_path, uri1, "agrovoc", {"en": "potato", "nb": "potet"})
    _write_labels_cache(tmp_path, uri2, "agrovoc", {"en": "carrot", "nb": "gulrot"})

    with patch("tingbok.services.skos._upstream_get_labels") as mock_upstream:
        result = get_labels_batch([uri1, uri2], ["en", "nb"], "agrovoc", tmp_path)

    mock_upstream.assert_not_called()
    assert result[uri1] == {"en": "potato", "nb": "potet"}
    assert result[uri2] == {"en": "carrot", "nb": "gulrot"}


def test_get_labels_batch_partial_cache(tmp_path: Path) -> None:
    """Cached URIs returned immediately; uncached ones trigger upstream."""
    uri1 = "http://aims.fao.org/aos/agrovoc/c_1"
    uri2 = "http://aims.fao.org/aos/agrovoc/c_2"
    _write_labels_cache(tmp_path, uri1, "agrovoc", {"en": "potato"})

    with patch("tingbok.services.skos._upstream_get_labels", return_value={"en": "carrot"}) as mock_upstream:
        result = get_labels_batch([uri1, uri2], ["en"], "agrovoc", tmp_path)

    mock_upstream.assert_called_once_with(uri2, "agrovoc", ["en"])
    assert result[uri1] == {"en": "potato"}
    assert result[uri2] == {"en": "carrot"}


def test_get_labels_batch_empty_input(tmp_path: Path) -> None:
    result = get_labels_batch([], ["en"], "agrovoc", tmp_path)
    assert result == {}


# ---------------------------------------------------------------------------
# Unit tests for cache stats
# ---------------------------------------------------------------------------


def test_cache_stats_empty(tmp_path: Path) -> None:
    stats = cache_stats(tmp_path)
    assert stats["concept_count"] == 0
    assert stats["labels_count"] == 0
    assert stats["not_found_count"] == 0


def test_cache_stats_counts_files(tmp_path: Path) -> None:
    _write_concept_cache(tmp_path, "potato", "en", "agrovoc", {"uri": "http://x/p", "prefLabel": "potato"})
    _write_concept_cache(tmp_path, "carrot", "en", "agrovoc", {"uri": "http://x/c", "prefLabel": "carrot"})
    _write_labels_cache(tmp_path, "http://x/p", "agrovoc", {"en": "potato"})
    _add_to_not_found_cache(tmp_path, "concept:agrovoc:en:xyzzy")

    stats = cache_stats(tmp_path)
    assert stats["concept_count"] == 2
    assert stats["labels_count"] == 1
    assert stats["not_found_count"] == 1


# ---------------------------------------------------------------------------
# HTTP endpoint tests — lookup and labels
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_skos_lookup_cache_hit(client, skos_cache_dir: Path) -> None:
    """GET /api/skos/lookup returns 200 when concept is in cache."""
    concept = {
        "uri": "http://aims.fao.org/aos/agrovoc/c_13551",
        "prefLabel": "potatoes",
        "source": "agrovoc",
        "broader": [{"uri": "http://aims.fao.org/aos/agrovoc/c_8079", "label": "vegetables"}],
    }
    _write_concept_cache(skos_cache_dir, "potatoes", "en", "agrovoc", concept)

    response = await client.get("/api/skos/lookup", params={"label": "potatoes", "lang": "en", "source": "agrovoc"})
    assert response.status_code == 200
    data = response.json()
    assert data["uri"] == "http://aims.fao.org/aos/agrovoc/c_13551"
    assert data["prefLabel"] == "potatoes"
    assert data["source"] == "agrovoc"
    broader_uris = [b["uri"] for b in data["broader"]]
    assert "http://aims.fao.org/aos/agrovoc/c_8079" in broader_uris


@pytest.mark.anyio
async def test_skos_lookup_not_found_cache(client, skos_cache_dir: Path) -> None:
    """GET /api/skos/lookup returns 404 when concept is in not-found cache."""
    _add_to_not_found_cache(skos_cache_dir, "concept:agrovoc:en:xyzzy")

    with patch("tingbok.services.skos._upstream_lookup") as mock_upstream:
        response = await client.get("/api/skos/lookup", params={"label": "xyzzy", "lang": "en", "source": "agrovoc"})
    mock_upstream.assert_not_called()
    assert response.status_code == 404


@pytest.mark.anyio
async def test_skos_lookup_cache_miss_upstream_found(client, skos_cache_dir: Path) -> None:
    """Cache miss triggers upstream fetch; returns 200 when upstream finds concept."""
    upstream_concept = {
        "uri": "http://aims.fao.org/aos/agrovoc/c_13551",
        "prefLabel": "potatoes",
        "source": "agrovoc",
        "broader": [],
    }
    with patch("tingbok.services.skos._upstream_lookup", return_value=(upstream_concept, False)):
        response = await client.get("/api/skos/lookup", params={"label": "potatoes", "lang": "en", "source": "agrovoc"})
    assert response.status_code == 200
    assert response.json()["uri"] == "http://aims.fao.org/aos/agrovoc/c_13551"


@pytest.mark.anyio
async def test_skos_lookup_cache_miss_upstream_not_found(client, skos_cache_dir: Path) -> None:
    """Cache miss with upstream not finding concept returns 404."""
    with patch("tingbok.services.skos._upstream_lookup", return_value=(None, False)):
        response = await client.get("/api/skos/lookup", params={"label": "xyzzy", "lang": "en", "source": "agrovoc"})
    assert response.status_code == 404


@pytest.mark.anyio
async def test_skos_lookup_upstream_error_returns_502(client, skos_cache_dir: Path) -> None:
    """Transient upstream error (e.g. 403/timeout) returns 502, not 404.

    The failure IS cached with a short TTL so it is not immediately retried on the
    next request.
    """
    with patch("tingbok.services.skos._upstream_lookup", return_value=(None, True)):
        response = await client.get("/api/skos/lookup", params={"label": "cumin", "lang": "nb", "source": "wikidata"})
    assert response.status_code == 502
    assert _is_in_not_found_cache(skos_cache_dir, "concept:wikidata:nb:cumin")


@pytest.mark.anyio
async def test_skos_lookup_missing_label_param(client, skos_cache_dir: Path) -> None:
    """GET /api/skos/lookup without label returns 422."""
    response = await client.get("/api/skos/lookup")
    assert response.status_code == 422


@pytest.mark.anyio
async def test_skos_labels_cache_hit(client, skos_cache_dir: Path) -> None:
    """GET /api/skos/labels returns cached labels."""
    uri = "http://aims.fao.org/aos/agrovoc/c_13551"
    _write_labels_cache(skos_cache_dir, uri, "agrovoc", {"en": "potatoes", "nb": "poteter", "de": "Kartoffeln"})

    response = await client.get("/api/skos/labels", params={"uri": uri, "languages": "en,nb,de", "source": "agrovoc"})
    assert response.status_code == 200
    data = response.json()
    assert data["labels"]["en"] == "potatoes"
    assert data["labels"]["nb"] == "poteter"
    assert data["labels"]["de"] == "Kartoffeln"


@pytest.mark.anyio
async def test_skos_labels_cache_miss_upstream(client, skos_cache_dir: Path) -> None:
    """Cache miss triggers upstream; returns available labels."""
    uri = "http://aims.fao.org/aos/agrovoc/c_13551"
    with patch("tingbok.services.skos._upstream_get_labels", return_value={"en": "potatoes", "nb": "poteter"}):
        response = await client.get("/api/skos/labels", params={"uri": uri, "languages": "en,nb", "source": "agrovoc"})
    assert response.status_code == 200
    data = response.json()
    assert data["labels"]["en"] == "potatoes"
    assert data["labels"]["nb"] == "poteter"


@pytest.mark.anyio
async def test_skos_labels_filters_requested_languages(client, skos_cache_dir: Path) -> None:
    """Only requested languages are returned even if cache has more."""
    uri = "http://aims.fao.org/aos/agrovoc/c_13551"
    _write_labels_cache(skos_cache_dir, uri, "agrovoc", {"en": "potatoes", "nb": "poteter", "de": "Kartoffeln"})

    response = await client.get("/api/skos/labels", params={"uri": uri, "languages": "en", "source": "agrovoc"})
    assert response.status_code == 200
    data = response.json()
    assert "en" in data["labels"]
    assert "nb" not in data["labels"]
    assert "de" not in data["labels"]


# ---------------------------------------------------------------------------
# HTTP endpoint tests — hierarchy
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_skos_hierarchy_found(client, skos_cache_dir: Path) -> None:
    """GET /api/skos/hierarchy returns paths when concept is cached."""
    root = {"uri": "http://x/food", "prefLabel": "food", "source": "agrovoc", "broader": []}
    child = {
        "uri": "http://x/veg",
        "prefLabel": "vegetables",
        "source": "agrovoc",
        "broader": [{"uri": "http://x/food", "label": "food"}],
    }
    leaf = {
        "uri": "http://x/potato",
        "prefLabel": "potatoes",
        "source": "agrovoc",
        "broader": [{"uri": "http://x/veg", "label": "vegetables"}],
    }
    for label, concept in [("food", root), ("vegetables", child), ("potatoes", leaf)]:
        _write_concept_cache(skos_cache_dir, label, "en", "agrovoc", concept)

    response = await client.get("/api/skos/hierarchy", params={"label": "potatoes", "lang": "en", "source": "agrovoc"})
    assert response.status_code == 200
    data = response.json()
    assert data["found"] is True
    assert "food/vegetables/potatoes" in data["paths"]
    assert "uri_map" in data
    assert data["uri_map"].get("food/vegetables/potatoes") == "http://x/potato"


@pytest.mark.anyio
async def test_skos_hierarchy_not_found(client, skos_cache_dir: Path) -> None:
    """GET /api/skos/hierarchy returns found=False when concept doesn't exist."""
    with patch("tingbok.services.skos._upstream_lookup", return_value=(None, False)):
        response = await client.get("/api/skos/hierarchy", params={"label": "xyzzy", "lang": "en", "source": "agrovoc"})
    assert response.status_code == 200
    data = response.json()
    assert data["found"] is False
    assert data["paths"] == []


@pytest.mark.anyio
async def test_skos_hierarchy_missing_label(client, skos_cache_dir: Path) -> None:
    """GET /api/skos/hierarchy without label returns 422."""
    response = await client.get("/api/skos/hierarchy")
    assert response.status_code == 422


# ---------------------------------------------------------------------------
# HTTP endpoint tests — batch labels
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_skos_labels_batch(client, skos_cache_dir: Path) -> None:
    """POST /api/skos/labels/batch returns labels for all requested URIs."""
    uri1 = "http://aims.fao.org/aos/agrovoc/c_1"
    uri2 = "http://aims.fao.org/aos/agrovoc/c_2"
    _write_labels_cache(skos_cache_dir, uri1, "agrovoc", {"en": "potato", "nb": "potet"})
    _write_labels_cache(skos_cache_dir, uri2, "agrovoc", {"en": "carrot", "nb": "gulrot"})

    response = await client.post(
        "/api/skos/labels/batch",
        json={"uris": [uri1, uri2], "languages": ["en", "nb"], "source": "agrovoc"},
    )
    assert response.status_code == 200
    data = response.json()
    assert data["labels"][uri1]["en"] == "potato"
    assert data["labels"][uri2]["nb"] == "gulrot"


@pytest.mark.anyio
async def test_skos_labels_batch_empty(client, skos_cache_dir: Path) -> None:
    """POST /api/skos/labels/batch with empty uris list returns empty dict."""
    response = await client.post(
        "/api/skos/labels/batch",
        json={"uris": [], "languages": ["en"], "source": "agrovoc"},
    )
    assert response.status_code == 200
    data = response.json()
    assert data["labels"] == {}


# ---------------------------------------------------------------------------
# HTTP endpoint tests — cache stats
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Tests for uri_to_source()
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("http://aims.fao.org/aos/agrovoc/c_3032", "agrovoc"),
        ("https://aims.fao.org/aos/agrovoc/c_3032", "agrovoc"),
        ("http://dbpedia.org/resource/Food", "dbpedia"),
        ("https://dbpedia.org/resource/Food", "dbpedia"),
        ("http://www.wikidata.org/entity/Q2095", "wikidata"),
        ("https://www.wikidata.org/entity/Q2095", "wikidata"),
        ("off:en:potatoes", "off"),
        ("gpt:632", "gpt"),
        ("https://tingbok.plann.no/api/vocabulary/food", None),
        ("https://example.com/unknown", None),
        ("", None),
    ],
)
def test_uri_to_source(uri: str, expected: str | None) -> None:
    """uri_to_source should map URIs to their source names."""
    assert uri_to_source(uri) == expected


# ---------------------------------------------------------------------------
# Tests for get_description()
# ---------------------------------------------------------------------------


def test_get_description_returns_none_when_not_cached(tmp_path: Path) -> None:
    """get_description returns None when no cache file exists and upstream has no description."""
    uri = "http://dbpedia.org/resource/Food"
    fake_response = {uri: {}}  # no rdfs:comment, no dbo:description

    mock_resp = type(
        "R", (), {"raise_for_status": lambda self: None, "json": lambda self: fake_response, "status_code": 200}
    )()

    with patch("niquests.Session") as mock_session_cls:
        mock_session_cls.return_value.__enter__ = lambda s: mock_session_cls.return_value
        mock_session_cls.return_value.__exit__ = lambda s, *a: None
        mock_session_cls.return_value.get.return_value = mock_resp
        result = get_description(uri, "dbpedia", "en", tmp_path)

    assert result is None


def test_get_description_reads_from_description_cache(tmp_path: Path) -> None:
    """get_description reads from its own description: cache key (not the labels cache)."""
    import hashlib
    import json
    import time

    uri = "http://dbpedia.org/resource/Food"
    source = "dbpedia"
    uri_hash = hashlib.md5(uri.encode()).hexdigest()[:16]  # noqa: S324
    cache_key = f"description:{source}:{uri_hash}"
    cache_path = _get_cache_path(tmp_path, cache_key)
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    data = {
        "uri": uri,
        "source": source,
        "labels": {"en": "Food"},
        "description": "Food is...",
        "_cached_at": time.time(),
    }
    with open(cache_path, "w", encoding="utf-8") as f:
        json.dump(data, f)

    result = get_description(uri, source, "en", tmp_path)
    assert result == "Food is..."


def test_get_description_dbpedia_fetches_from_api(tmp_path: Path) -> None:
    """get_description fetches from DBpedia data API and caches the description."""
    uri = "http://dbpedia.org/resource/Food"
    fake_response = {
        uri: {
            "http://www.w3.org/2000/01/rdf-schema#label": [{"lang": "en", "value": "Food", "type": "literal"}],
            "http://www.w3.org/2000/01/rdf-schema#comment": [
                {"lang": "en", "value": "Food is any substance consumed to provide nutrition.", "type": "literal"},
                {"lang": "de", "value": "Essen ist...", "type": "literal"},
            ],
        }
    }

    mock_resp = type(
        "R", (), {"raise_for_status": lambda self: None, "json": lambda self: fake_response, "status_code": 200}
    )()

    with patch("niquests.Session") as mock_session_cls:
        mock_session_cls.return_value.__enter__ = lambda s: mock_session_cls.return_value
        mock_session_cls.return_value.__exit__ = lambda s, *a: None
        mock_session_cls.return_value.get.return_value = mock_resp
        result = get_description(uri, "dbpedia", "en", tmp_path)

    assert result == "Food is any substance consumed to provide nutrition."

    # Should also be cached now
    result2 = get_description(uri, "dbpedia", "en", tmp_path)
    assert result2 == "Food is any substance consumed to provide nutrition."


def test_get_description_wikidata_fetches_from_api(tmp_path: Path) -> None:
    """get_description fetches from Wikidata descriptions API and caches."""
    uri = "http://www.wikidata.org/entity/Q2095"
    fake_response = {"en": "any nutritional substance consumed to provide energy", "nb": "mat"}

    mock_resp = type(
        "R", (), {"raise_for_status": lambda self: None, "json": lambda self: fake_response, "status_code": 200}
    )()

    with patch("niquests.Session") as mock_session_cls:
        mock_session_cls.return_value.__enter__ = lambda s: mock_session_cls.return_value
        mock_session_cls.return_value.__exit__ = lambda s, *a: None
        mock_session_cls.return_value.get.return_value = mock_resp
        result = get_description(uri, "wikidata", "en", tmp_path)

    assert result == "any nutritional substance consumed to provide energy"


def test_get_description_dbpedia_falls_back_to_dbo_description(tmp_path: Path) -> None:
    """get_description falls back to dbo:description when rdfs:comment is absent (e.g. DBpedia Tool)."""
    uri = "http://dbpedia.org/resource/Tool"
    fake_response = {
        uri: {
            "http://dbpedia.org/ontology/description": [
                {"lang": "en", "value": "physical item that can be used to achieve a goal", "type": "literal"},
            ],
        }
    }

    mock_resp = type(
        "R", (), {"raise_for_status": lambda self: None, "json": lambda self: fake_response, "status_code": 200}
    )()

    with patch("niquests.Session") as mock_session_cls:
        mock_session_cls.return_value.__enter__ = lambda s: mock_session_cls.return_value
        mock_session_cls.return_value.__exit__ = lambda s, *a: None
        mock_session_cls.return_value.get.return_value = mock_resp
        result = get_description(uri, "dbpedia", "en", tmp_path)

    assert result == "physical item that can be used to achieve a goal"


def test_get_description_unsupported_source_returns_none(tmp_path: Path) -> None:
    """get_description returns None for sources without description support."""
    result = get_description("http://aims.fao.org/aos/agrovoc/c_3032", "agrovoc", "en", tmp_path)
    assert result is None


def test_get_description_independent_of_labels_cache(tmp_path: Path) -> None:
    """get_description must not be blocked by a labels cache entry without description."""
    import hashlib
    import json
    import time

    uri = "http://dbpedia.org/resource/Food"
    source = "dbpedia"
    uri_hash = hashlib.md5(uri.encode()).hexdigest()[:16]  # noqa: S324

    # Simulate labels having been cached (without description key)
    labels_cache_key = f"labels:{source}:{uri_hash}"
    labels_cache_path = _get_cache_path(tmp_path, labels_cache_key)
    labels_cache_path.parent.mkdir(parents=True, exist_ok=True)
    with open(labels_cache_path, "w", encoding="utf-8") as f:
        json.dump({"uri": uri, "source": source, "labels": {"en": "Food"}, "_cached_at": time.time()}, f)

    # get_description should still fetch from API (different cache key)
    fake_response = {
        uri: {
            "http://www.w3.org/2000/01/rdf-schema#comment": [
                {"lang": "en", "value": "Food is nutrition.", "type": "literal"},
            ],
        }
    }
    mock_resp = type(
        "R", (), {"raise_for_status": lambda self: None, "json": lambda self: fake_response, "status_code": 200}
    )()

    with patch("niquests.Session") as mock_session_cls:
        mock_session_cls.return_value.__enter__ = lambda s: mock_session_cls.return_value
        mock_session_cls.return_value.__exit__ = lambda s, *a: None
        mock_session_cls.return_value.get.return_value = mock_resp
        result = get_description(uri, source, "en", tmp_path)

    assert result == "Food is nutrition."


# ---------------------------------------------------------------------------
# Tests for get_labels() caching on HTTP errors
# ---------------------------------------------------------------------------


def test_get_labels_caches_empty_result_on_http_error(tmp_path: Path) -> None:
    """get_labels should cache empty result on HTTP error (e.g. 404) to avoid re-querying."""
    import niquests

    uri = "http://dbpedia.org/resource/Nonexistent"
    source = "dbpedia"

    call_count = [0]

    def raise_http_error(self):
        call_count[0] += 1
        raise niquests.exceptions.HTTPError("404 Not Found")

    mock_resp = type("R", (), {"raise_for_status": raise_http_error, "status_code": 404})()

    with patch("niquests.Session") as mock_session_cls:
        mock_session_cls.return_value.__enter__ = lambda s: mock_session_cls.return_value
        mock_session_cls.return_value.__exit__ = lambda s, *a: None
        mock_session_cls.return_value.get.return_value = mock_resp

        result1 = get_labels(uri, ["en", "nb"], source, tmp_path)
        result2 = get_labels(uri, ["en", "nb"], source, tmp_path)

    assert result1 == {}
    assert result2 == {}
    # API should only be called once — second call served from cache
    assert call_count[0] == 1


def test_get_labels_does_not_cache_on_transient_error(tmp_path: Path) -> None:
    """get_labels should NOT cache on transient errors (timeout, connection failure)."""
    import niquests

    uri = "http://dbpedia.org/resource/Food"
    source = "dbpedia"

    call_count = [0]

    def raise_timeout(self):
        call_count[0] += 1
        raise niquests.exceptions.ConnectionError("Connection refused")

    mock_resp = type("R", (), {"raise_for_status": raise_timeout})()

    with patch("niquests.Session") as mock_session_cls:
        mock_session_cls.return_value.__enter__ = lambda s: mock_session_cls.return_value
        mock_session_cls.return_value.__exit__ = lambda s, *a: None
        mock_session_cls.return_value.get.return_value = mock_resp

        result1 = get_labels(uri, ["en"], source, tmp_path)
        result2 = get_labels(uri, ["en"], source, tmp_path)

    assert result1 == {}
    assert result2 == {}
    # API called both times — transient error should not be cached
    assert call_count[0] == 2


def test_get_labels_caches_empty_result_when_no_labels_found(tmp_path: Path) -> None:
    """get_labels should cache even when the API returns 200 but no matching labels."""
    uri = "http://dbpedia.org/resource/Food"
    source = "dbpedia"

    call_count = [0]

    def counting_get(url, **kwargs):
        call_count[0] += 1
        # Return response with empty data for this URI
        return type(
            "R",
            (),
            {
                "raise_for_status": lambda self: None,
                "json": lambda self: {uri: {}},  # URI present but no labels
                "status_code": 200,
            },
        )()

    with patch("niquests.Session") as mock_session_cls:
        mock_session_cls.return_value.__enter__ = lambda s: mock_session_cls.return_value
        mock_session_cls.return_value.__exit__ = lambda s, *a: None
        mock_session_cls.return_value.get.side_effect = counting_get

        result1 = get_labels(uri, ["en"], source, tmp_path)
        result2 = get_labels(uri, ["en"], source, tmp_path)

    assert result1 == {}
    assert result2 == {}
    # API should only be called once
    assert call_count[0] == 1


@pytest.mark.anyio
async def test_skos_cache_stats(client, skos_cache_dir: Path) -> None:
    """GET /api/skos/cache returns cache statistics."""
    _write_concept_cache(skos_cache_dir, "potato", "en", "agrovoc", {"uri": "http://x/p", "prefLabel": "potato"})
    _write_labels_cache(skos_cache_dir, "http://x/p", "agrovoc", {"en": "potato"})
    _add_to_not_found_cache(skos_cache_dir, "concept:agrovoc:en:xyzzy")

    response = await client.get("/api/skos/cache")
    assert response.status_code == 200
    data = response.json()
    assert data["concept_count"] >= 1
    assert data["labels_count"] >= 1
    assert data["not_found_count"] >= 1
    assert "cache_dir" in data


# ---------------------------------------------------------------------------
# DBpedia label quality: HTML stripping and similarity threshold
# ---------------------------------------------------------------------------


def _make_dbpedia_response(label: str, resource_uri: str) -> dict:
    """Build a minimal DBpedia Lookup API response dict."""
    return {"docs": [{"resource": [resource_uri], "label": [label]}]}


def test_lookup_dbpedia_strips_html_from_label(tmp_path: Path) -> None:
    """DBpedia labels with HTML highlight markup are stripped before caching."""
    from tingbok.services.skos import _lookup_dbpedia

    response_data = _make_dbpedia_response("<b>Plastic</b> <b>bag</b>", "http://dbpedia.org/resource/Plastic_bag")
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        with patch("tingbok.services.skos._get_broader_dbpedia", return_value=[]):
            result, failed = _lookup_dbpedia("plastic bag", "en")

    assert not failed
    assert result is not None
    assert "<b>" not in result["prefLabel"]
    assert result["prefLabel"] == "Plastic bag"


def test_lookup_dbpedia_rejects_low_similarity_fallback(tmp_path: Path) -> None:
    """When no exact match, a first result unrelated to the query returns None."""
    from tingbok.services.skos import _lookup_dbpedia

    # "mounting tool" → DBpedia happens to return "List of Naruto episodes" first
    response_data = _make_dbpedia_response(
        "List of Naruto episodes", "http://dbpedia.org/resource/List_of_Naruto_episodes"
    )
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        result, failed = _lookup_dbpedia("mounting tool", "en")

    assert not failed
    assert result is None  # Low-similarity first result must be rejected


@pytest.mark.parametrize(
    ("query", "candidate"),
    [
        # The query as the head of a longer name is a narrower sense of it
        # (or a proper name), never the query itself.
        ("agent", "Free agent"),
        ("heritage", "English Heritage"),
    ],
)
def test_lookup_dbpedia_rejects_qualified_sense_fallback(query: str, candidate: str) -> None:
    from tingbok.services.skos import _lookup_dbpedia

    response_data = _make_dbpedia_response(candidate, f"http://dbpedia.org/resource/{candidate.replace(' ', '_')}")
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        with (
            patch("tingbok.services.skos._get_broader_dbpedia", return_value=[]),
            patch("tingbok.services.skos._fetch_dbpedia_document", return_value=None),
        ):
            result, failed = _lookup_dbpedia(query, "en")

    assert not failed
    assert result is None


@pytest.mark.parametrize(
    ("query", "candidate", "accepted"),
    [
        ("agent", "Free agent", False),
        ("heritage", "English Heritage", False),
        ("bread crumbs", "Bread crumb", True),
        # The query qualifying a longer name is still accepted, as before.
        ("teddy", "Teddy bear", True),
    ],
)
def test_fallback_similarity_rejects_a_qualified_sense(query: str, candidate: str, accepted: bool) -> None:
    from tingbok.services.skos import _LOOKUP_SIMILARITY_THRESHOLD, _label_similarity

    assert (_label_similarity(query, candidate) >= _LOOKUP_SIMILARITY_THRESHOLD) is accepted


def test_lookup_dbpedia_accepts_similar_fallback(tmp_path: Path) -> None:
    """A first result sufficiently similar to the query is accepted."""
    from tingbok.services.skos import _lookup_dbpedia

    # "bread crumbs" → DBpedia returns "Bread crumb" (singular, high similarity)
    response_data = _make_dbpedia_response("Bread crumb", "http://dbpedia.org/resource/Bread_crumb")
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        with patch("tingbok.services.skos._get_broader_dbpedia", return_value=[]):
            result, failed = _lookup_dbpedia("bread crumbs", "en")

    assert not failed
    assert result is not None  # High-similarity result accepted


def test_lookup_dbpedia_filters_list_articles_from_hierarchy(tmp_path: Path) -> None:
    """DBpedia 'List_of_*' URIs are skipped during broader-concept traversal."""
    from tingbok.services.skos import _lookup_dbpedia

    resource_uri = "http://dbpedia.org/resource/Bread_crumbs"
    response_data = _make_dbpedia_response("Bread crumbs", resource_uri)
    broader_with_list = [
        {"uri": "http://dbpedia.org/resource/List_of_ancient_dishes", "label": "List of ancient dishes"},
        {"uri": "http://dbpedia.org/resource/Bread", "label": "Bread"},
    ]
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        with patch("tingbok.services.skos._get_broader_dbpedia", return_value=broader_with_list):
            result, failed = _lookup_dbpedia("bread crumbs", "en")

    assert not failed
    assert result is not None
    broader_uris = [b["uri"] for b in result["broader"]]
    assert "http://dbpedia.org/resource/List_of_ancient_dishes" not in broader_uris
    assert "http://dbpedia.org/resource/Bread" in broader_uris


def test_lookup_dbpedia_rejects_list_article_as_primary_result(tmp_path: Path) -> None:
    """A List_of_* URI returned as the primary DBpedia result is rejected outright."""
    from tingbok.services.skos import _lookup_dbpedia

    # DBpedia returns a list article as the only result
    response_data = {
        "docs": [
            {"resource": ["http://dbpedia.org/resource/List_of_Naruto_episodes"], "label": ["List of Naruto episodes"]}
        ]
    }
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        result, failed = _lookup_dbpedia("mounting tool", "en")

    assert not failed
    assert result is None


def _make_dbpedia_response_with_types(label: str, resource_uri: str, types: list[str]) -> dict:
    """Build a DBpedia Lookup API response with explicit RDF type URIs."""
    return {"docs": [{"resource": [resource_uri], "label": [label], "type": types}]}


def _make_wikidata_entity_response(qid: str, p31_qids: list[str], has_coordinate: bool = False) -> dict:
    """Build a minimal wbgetentities response for filtering tests."""
    p31_claims = [{"mainsnak": {"snaktype": "value", "datavalue": {"value": {"id": q}}}} for q in p31_qids]
    claims: dict = {"P279": [], "P31": p31_claims}
    if has_coordinate:
        claims["P625"] = [{"mainsnak": {"snaktype": "value"}}]
    return {"entities": {qid: {"claims": claims, "labels": {}}}}


def test_lookup_dbpedia_filters_persons(tmp_path: Path) -> None:
    """DBpedia result typed as dbo:Person should be rejected."""
    from tingbok.services.skos import _lookup_dbpedia

    response_data = _make_dbpedia_response_with_types(
        "Martin",
        "http://dbpedia.org/resource/Martin",
        ["http://dbpedia.org/ontology/Person", "http://schema.org/Person"],
    )
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        result, failed = _lookup_dbpedia("martin", "en")

    assert not failed
    assert result is None, "Person entity must be filtered out"


def test_lookup_dbpedia_filters_populated_places(tmp_path: Path) -> None:
    """DBpedia result typed as dbo:PopulatedPlace should be rejected."""
    from tingbok.services.skos import _lookup_dbpedia

    response_data = _make_dbpedia_response_with_types(
        "Berlin",
        "http://dbpedia.org/resource/Berlin",
        ["http://dbpedia.org/ontology/PopulatedPlace", "http://dbpedia.org/ontology/City"],
    )
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        result, failed = _lookup_dbpedia("berlin", "en")

    assert not failed
    assert result is None, "PopulatedPlace entity must be filtered out"


def test_lookup_dbpedia_filters_natural_places(tmp_path: Path) -> None:
    """DBpedia result typed as dbo:NaturalPlace should be rejected."""
    from tingbok.services.skos import _lookup_dbpedia

    response_data = _make_dbpedia_response_with_types(
        "Rhine",
        "http://dbpedia.org/resource/Rhine",
        ["http://dbpedia.org/ontology/NaturalPlace", "http://dbpedia.org/ontology/River"],
    )
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        result, failed = _lookup_dbpedia("rhine", "en")

    assert not failed
    assert result is None, "NaturalPlace entity must be filtered out"


def test_lookup_dbpedia_accepts_normal_concept(tmp_path: Path) -> None:
    """DBpedia result with no blocked types should be accepted."""
    from tingbok.services.skos import _lookup_dbpedia

    response_data = _make_dbpedia_response_with_types(
        "Bread",
        "http://dbpedia.org/resource/Bread",
        ["http://dbpedia.org/ontology/Food", "http://schema.org/Thing"],
    )
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        with patch("tingbok.services.skos._get_broader_dbpedia", return_value=[]):
            result, failed = _lookup_dbpedia("bread", "en")

    assert not failed
    assert result is not None, "Normal food concept must be accepted"


def test_lookup_wikidata_filters_human_p31(tmp_path: Path) -> None:
    """Wikidata entity with P31=Q5 (human) should be rejected."""
    from tingbok.services.skos import _lookup_wikidata

    search_response = {"search": [{"id": "Q12345", "label": "Some Person", "description": "Norwegian politician"}]}
    entity_response = _make_wikidata_entity_response("Q12345", p31_qids=["Q5"])  # Q5 = human

    responses = iter([search_response, entity_response])

    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.side_effect = lambda: next(responses)
        result, failed = _lookup_wikidata("some person", "en")

    assert not failed
    assert result is None, "Human entity must be filtered out"


def test_lookup_wikidata_filters_entity_with_coordinate_location(tmp_path: Path) -> None:
    """Wikidata entity with P625 (coordinate location) should be rejected."""
    from tingbok.services.skos import _lookup_wikidata

    search_response = {
        "search": [{"id": "Q64", "label": "Berlin", "description": "capital and largest city of Germany"}]
    }
    entity_response = _make_wikidata_entity_response("Q64", p31_qids=["Q515"], has_coordinate=True)

    responses = iter([search_response, entity_response])

    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.side_effect = lambda: next(responses)
        result, failed = _lookup_wikidata("berlin", "en")

    assert not failed
    assert result is None, "Geographic entity with coordinate must be filtered out"


def test_lookup_wikidata_accepts_normal_concept(tmp_path: Path) -> None:
    """Wikidata entity with no blocked P31 and no P625 should be accepted."""
    from tingbok.services.skos import _lookup_wikidata

    search_response = {"search": [{"id": "Q7802", "label": "bread", "description": "food made from dough"}]}
    # P31 = Q2095 (food) — not in blocklist, no P625
    entity_response = _make_wikidata_entity_response("Q7802", p31_qids=["Q2095"], has_coordinate=False)
    # Third response: _batch_fetch_p279(["Q2095"]) — no blocked ancestors
    p279_response: dict = {"entities": {}}
    # Fourth response: _batch_fetch_p31(["Q2095"]) — no blocked ancestors
    p31_response: dict = {"entities": {}}

    responses = iter([search_response, entity_response, p279_response, p31_response])

    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.side_effect = lambda: next(responses)
        result, failed = _lookup_wikidata("bread", "en")

    assert not failed
    assert result is not None, "Normal food concept must be accepted"


def test_lookup_wikidata_filters_film_p31(tmp_path: Path) -> None:
    """Wikidata entity with P31=Q11424 (film) should be rejected.

    Specific films/books/etc. are titles, not category concepts — a query like
    'sopping' must not resolve to the film 'Sopping Wet Married Teacher ...'.
    """
    from tingbok.services.skos import _lookup_wikidata

    search_response = {"search": [{"id": "Q7563193", "label": "Sopping", "description": "2009 film"}]}
    entity_response = _make_wikidata_entity_response("Q7563193", p31_qids=["Q11424"])  # Q11424 = film

    responses = iter([search_response, entity_response])

    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.side_effect = lambda: next(responses)
        result, failed = _lookup_wikidata("sopping", "en")

    assert not failed
    assert result is None, "Film entity must be filtered out"


def test_lookup_wikidata_filters_book_p31(tmp_path: Path) -> None:
    """Wikidata entity with P31=Q571 (book) should be rejected."""
    from tingbok.services.skos import _lookup_wikidata

    search_response = {"search": [{"id": "Q12384", "label": "Some Novel", "description": "1998 novel"}]}
    entity_response = _make_wikidata_entity_response("Q12384", p31_qids=["Q571"])  # Q571 = book

    responses = iter([search_response, entity_response])

    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.side_effect = lambda: next(responses)
        result, failed = _lookup_wikidata("some novel", "en")

    assert not failed
    assert result is None, "Book entity must be filtered out"


def test_lookup_wikidata_filters_creative_work_subtype_via_ancestor(tmp_path: Path) -> None:
    """A film subtype not in the fast-path list is still rejected via its blocked ancestor.

    The entity's P31 (an obscure audiovisual-work subclass) is not itself in the
    direct blocklist, but its P279 (subclass-of) chain reaches 'audiovisual work',
    a blocked creative-work ancestor.
    """
    from tingbok.services.skos import _lookup_wikidata

    search_response = {"search": [{"id": "Q999001", "label": "Some Title", "description": "an obscure release"}]}
    # P31 = Q888001 (some audiovisual-work subclass not in the direct fast-path list)
    entity_response = _make_wikidata_entity_response("Q999001", p31_qids=["Q888001"])
    # _batch_fetch_p279(["Q888001"]) -> Q888001 is subclass of Q2431196 (audiovisual work)
    p279_response = {
        "entities": {
            "Q888001": {
                "claims": {"P279": [{"mainsnak": {"snaktype": "value", "datavalue": {"value": {"id": "Q2431196"}}}}]}
            }
        }
    }

    responses = iter([search_response, entity_response, p279_response])

    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.side_effect = lambda: next(responses)
        result, failed = _lookup_wikidata("some title", "en")

    assert not failed
    assert result is None, "Creative-work subtype must be filtered out via ancestor"


def test_lookup_concept_evicts_stale_dbpedia_list_article_cache(tmp_path: Path) -> None:
    """A cached DBpedia result with a List_of_* URI is evicted and re-fetched."""
    from tingbok.services.skos import _get_cache_path, _save_to_cache, lookup_concept

    # Seed cache with a stale bad result
    cache_key = "concept:dbpedia:en:mounting tool"
    cache_path = _get_cache_path(tmp_path, cache_key)
    stale = {
        "uri": "http://dbpedia.org/resource/List_of_Naruto_episodes",
        "prefLabel": "List of Naruto episodes",
        "source": "dbpedia",
        "broader": [],
    }
    _save_to_cache(cache_path, stale)

    # Upstream returns nothing for the re-fetch
    with patch("tingbok.services.skos._upstream_lookup", return_value=(None, False)):
        result = lookup_concept("mounting tool", "en", "dbpedia", tmp_path)

    assert result is None
    assert not cache_path.exists()  # evicted


def test_lookup_dbpedia_filters_disambiguation_pages(tmp_path: Path) -> None:
    """DBpedia result typed as dbo:DisambiguationPage should be rejected."""
    from tingbok.services.skos import _lookup_dbpedia

    response_data = _make_dbpedia_response_with_types(
        "Nail",
        "http://dbpedia.org/resource/Nail_(disambiguation)",
        ["http://dbpedia.org/ontology/DisambiguationPage"],
    )
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        result, failed = _lookup_dbpedia("nail", "en")

    assert not failed
    assert result is None, "Disambiguation page must be filtered out"


def test_lookup_concept_evicts_stale_dbpedia_disambiguation_cache(tmp_path: Path) -> None:
    """A cached DBpedia result with a _(disambiguation) URI is evicted and re-fetched."""
    from tingbok.services.skos import _get_cache_path, _save_to_cache, lookup_concept

    cache_key = "concept:dbpedia:en:nail"
    cache_path = _get_cache_path(tmp_path, cache_key)
    stale = {
        "uri": "http://dbpedia.org/resource/Nail_(disambiguation)",
        "prefLabel": "Nail",
        "source": "dbpedia",
        "broader": [],
    }
    _save_to_cache(cache_path, stale)

    with patch("tingbok.services.skos._upstream_lookup", return_value=(None, False)):
        result = lookup_concept("nail", "en", "dbpedia", tmp_path)

    assert result is None
    assert not cache_path.exists()  # evicted


# ---------------------------------------------------------------------------
# is_junk_uri  (public, pattern-only)
# ---------------------------------------------------------------------------


def test_is_junk_uri_list_article() -> None:
    from tingbok.services.skos import is_junk_uri

    assert is_junk_uri("https://dbpedia.org/resource/List_of_cleaning_tools")
    assert is_junk_uri("https://dbpedia.org/resource/Lists_of_animals")


def test_is_junk_uri_disambiguation() -> None:
    from tingbok.services.skos import is_junk_uri

    assert is_junk_uri("https://dbpedia.org/resource/Nail_(disambiguation)")


def test_is_junk_uri_normal_concept() -> None:
    from tingbok.services.skos import is_junk_uri

    assert not is_junk_uri("https://dbpedia.org/resource/Food")
    assert not is_junk_uri("https://www.wikidata.org/entity/Q2095")
    assert not is_junk_uri("off:en:some-category")


# ---------------------------------------------------------------------------
# is_non_concept_uri  (public, may fetch from network)
# ---------------------------------------------------------------------------


def _dbpedia_data_response(local: str, types: list[str]) -> dict:
    """Build a minimal DBpedia data-endpoint JSON response."""
    resource_key = f"http://dbpedia.org/resource/{local}"
    type_entries = [{"type": "uri", "value": t} for t in types]
    return {resource_key: {"http://www.w3.org/1999/02/22-rdf-syntax-ns#type": type_entries}}


def test_is_non_concept_uri_junk_pattern_no_network() -> None:
    """is_non_concept_uri returns True for junk URI patterns without network calls."""
    from tingbok.services.skos import is_non_concept_uri

    # No patching — the function must not make any network calls for these
    assert is_non_concept_uri("https://dbpedia.org/resource/List_of_foods") is True
    assert is_non_concept_uri("https://dbpedia.org/resource/Nail_(disambiguation)") is True


def test_is_non_concept_uri_dbpedia_person_blocked() -> None:
    from tingbok.services.skos import is_non_concept_uri

    response_data = _dbpedia_data_response("Martin", ["http://dbpedia.org/ontology/Person"])
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        result = is_non_concept_uri("https://dbpedia.org/resource/Martin")

    assert result is True


def test_is_non_concept_uri_dbpedia_valid_concept() -> None:
    from tingbok.services.skos import is_non_concept_uri

    response_data = _dbpedia_data_response("Bread", ["http://dbpedia.org/ontology/Food"])
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        result = is_non_concept_uri("https://dbpedia.org/resource/Bread")

    assert result is False


#: Teddy_Stadium as DBpedia serves it: no rdf:type at all, but coordinates,
#: a tenant and a construction date — an untyped place, not a household thing.
_TEDDY_STADIUM = "http://dbpedia.org/resource/Teddy_Stadium"
_TEDDY_STADIUM_DATA = {
    _TEDDY_STADIUM: {
        "http://www.w3.org/2003/01/geo/wgs84_pos#lat": [{"type": "literal", "value": "31.75"}],
        "http://www.w3.org/2003/01/geo/wgs84_pos#long": [{"type": "literal", "value": "35.19"}],
        "http://www.georss.org/georss/point": [{"type": "literal", "value": "31.75 35.19"}],
        "http://dbpedia.org/ontology/tenant": [{"type": "uri", "value": "http://dbpedia.org/resource/Beitar"}],
        "http://dbpedia.org/ontology/buildingStartDate": [{"type": "literal", "value": "1990"}],
        "http://www.w3.org/2000/01/rdf-schema#label": [{"type": "literal", "lang": "en", "value": "Teddy Stadium"}],
    }
}


@pytest.mark.parametrize(
    "prop",
    [
        "http://www.w3.org/2003/01/geo/wgs84_pos#lat",
        "http://www.w3.org/2003/01/geo/wgs84_pos#long",
        "http://www.w3.org/2003/01/geo/wgs84_pos#geometry",
        "http://www.georss.org/georss/point",
        "http://dbpedia.org/ontology/tenant",
        "http://dbpedia.org/property/tenants",
        "http://dbpedia.org/ontology/buildingStartDate",
    ],
)
def test_is_non_concept_uri_dbpedia_untyped_place_blocked(prop: str) -> None:
    """A DBpedia resource with coordinates or building facts is a place, typed or not."""
    from tingbok.services.skos import is_non_concept_uri

    response_data = {"http://dbpedia.org/resource/Somewhere": {prop: [{"type": "literal", "value": "1"}]}}
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        result = is_non_concept_uri("https://dbpedia.org/resource/Somewhere")

    assert result is True


def _dbpedia_by_url(lookup: dict, data: dict):
    """A Session.get side effect: the Lookup API answers *lookup*, the data endpoint *data*."""
    from unittest.mock import MagicMock

    def get(url: str, **_kwargs: object) -> MagicMock:
        response = MagicMock()
        response.raise_for_status.return_value = None
        response.json.return_value = lookup if "lookup.dbpedia.org" in url else data
        return response

    return get


def test_lookup_dbpedia_rejects_untyped_stadium() -> None:
    """'teddy' must not resolve to Teddy_Stadium, which Lookup returns untyped."""
    from tingbok.services.skos import _lookup_dbpedia

    lookup = {"docs": [{"resource": [_TEDDY_STADIUM], "label": ["<B>Teddy</B> Stadium"]}]}
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.side_effect = _dbpedia_by_url(lookup, _TEDDY_STADIUM_DATA)
        result, failed = _lookup_dbpedia("teddy", "en")

    assert not failed
    assert result is None, "a stadium is not a thing in a household inventory"


def test_lookup_dbpedia_accepts_thing_without_place_properties() -> None:
    """The resource check passes an ordinary thing such as Teddy_bear."""
    from tingbok.services.skos import _lookup_dbpedia

    uri = "http://dbpedia.org/resource/Teddy_bear"
    lookup = {"docs": [{"resource": [uri], "label": ["<B>Teddy</B> bear"]}]}
    data = {uri: {"http://dbpedia.org/property/height": [{"type": "literal", "value": "30"}]}}
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.side_effect = _dbpedia_by_url(lookup, data)
        result, failed = _lookup_dbpedia("teddy bear", "en")

    assert not failed
    assert result is not None
    assert result["uri"] == uri


def test_lookup_dbpedia_failed_data_fetch_does_not_block() -> None:
    """A failed resource-data fetch leaves the Lookup hit accepted."""
    from unittest.mock import MagicMock

    import niquests

    from tingbok.services.skos import _lookup_dbpedia

    uri = "http://dbpedia.org/resource/Teddy_bear"
    lookup = {"docs": [{"resource": [uri], "label": ["Teddy bear"]}]}

    def get(url: str, **_kwargs: object) -> MagicMock:
        if "lookup.dbpedia.org" not in url:
            raise niquests.exceptions.RequestException("timeout")
        response = MagicMock()
        response.raise_for_status.return_value = None
        response.json.return_value = lookup
        return response

    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        mock_sess.return_value.__enter__.return_value.get.side_effect = get
        result, failed = _lookup_dbpedia("teddy bear", "en")

    assert not failed
    assert result is not None
    assert result["uri"] == uri


def test_lookup_dbpedia_fetches_the_data_document_once() -> None:
    """The place check and the broader lookup share one data-endpoint fetch."""
    from tingbok.services.skos import _lookup_dbpedia

    uri = "http://dbpedia.org/resource/Teddy_bear"
    lookup = {"docs": [{"resource": [uri], "label": ["Teddy bear"]}]}
    data = {
        uri: {
            "http://www.w3.org/2004/02/skos/core#broader": [{"type": "uri", "value": "http://dbpedia.org/resource/Toy"}]
        }
    }
    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.side_effect = _dbpedia_by_url(lookup, data)
        result, _failed = _lookup_dbpedia("teddy bear", "en")
        data_calls = [c for c in sess.get.call_args_list if "lookup.dbpedia.org" not in c.args[0]]

    assert result is not None
    assert [b["uri"] for b in result["broader"]] == ["http://dbpedia.org/resource/Toy"]
    assert len(data_calls) == 1


def test_is_non_concept_uri_dbpedia_network_error_returns_none() -> None:
    import niquests

    from tingbok.services.skos import is_non_concept_uri

    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.side_effect = niquests.exceptions.RequestException("timeout")
        result = is_non_concept_uri("https://dbpedia.org/resource/Bread")

    assert result is None


def test_is_non_concept_uri_wikidata_disambiguation_blocked() -> None:
    from tingbok.services.skos import is_non_concept_uri

    fake_entity = {"claims": {"P31": [{"mainsnak": {"snaktype": "value", "datavalue": {"value": {"id": "Q4167410"}}}}]}}
    with patch("tingbok.services.skos._fetch_wikidata_entity_by_qid", return_value=fake_entity):
        result = is_non_concept_uri("https://www.wikidata.org/entity/Q99999")

    assert result is True


def test_is_non_concept_uri_wikidata_valid_concept() -> None:
    from tingbok.services.skos import is_non_concept_uri

    fake_entity = {"claims": {"P31": [{"mainsnak": {"snaktype": "value", "datavalue": {"value": {"id": "Q2095"}}}}]}}
    with patch("tingbok.services.skos._fetch_wikidata_entity_by_qid", return_value=fake_entity):
        # P31=Q2095 (food) is a valid concept, so the secondary P279/P31 ancestor
        # checks run — mock them to avoid real Wikidata network calls.
        with patch("tingbok.services.skos._batch_fetch_p279", return_value=frozenset()):
            with patch("tingbok.services.skos._batch_fetch_p31", return_value=frozenset()):
                result = is_non_concept_uri("https://www.wikidata.org/entity/Q7802")

    assert result is False


def test_is_non_concept_uri_wikidata_family_name_blocked() -> None:
    """Wikidata items that are family names (P31=Q101352) should be rejected."""
    from tingbok.services.skos import is_non_concept_uri

    # Q37013115 is the "Tools" family name — P31 = Q101352 (family name)
    fake_entity = {"claims": {"P31": [{"mainsnak": {"snaktype": "value", "datavalue": {"value": {"id": "Q101352"}}}}]}}
    with patch("tingbok.services.skos._fetch_wikidata_entity_by_qid", return_value=fake_entity):
        result = is_non_concept_uri("https://www.wikidata.org/entity/Q37013115")

    assert result is True


def test_is_non_concept_uri_wikidata_given_name_blocked() -> None:
    """Wikidata items that are given names (P31=Q202444) should be rejected."""
    from tingbok.services.skos import is_non_concept_uri

    fake_entity = {"claims": {"P31": [{"mainsnak": {"snaktype": "value", "datavalue": {"value": {"id": "Q202444"}}}}]}}
    with patch("tingbok.services.skos._fetch_wikidata_entity_by_qid", return_value=fake_entity):
        result = is_non_concept_uri("https://www.wikidata.org/entity/Q99999")

    assert result is True


def test_is_non_concept_uri_wikidata_anthroponym_subclass_blocked() -> None:
    """Entities whose P31 value is an unknown subclass of anthroponym (Q10856962) are rejected."""
    from tingbok.services.skos import is_non_concept_uri

    # Hypothetical name type not in the fast-path direct blocklist
    fake_entity = {"claims": {"P31": [{"mainsnak": {"snaktype": "value", "datavalue": {"value": {"id": "Q9999991"}}}}]}}
    with patch("tingbok.services.skos._fetch_wikidata_entity_by_qid", return_value=fake_entity):
        with patch("tingbok.services.skos._batch_fetch_p279", return_value=frozenset({"Q10856962"})):
            result = is_non_concept_uri("https://www.wikidata.org/entity/Q9999991")

    assert result is True


def test_is_non_concept_uri_wikidata_p279_network_error_does_not_block() -> None:
    """A network error during P279 ancestor fetch should not cause a false positive block."""
    from tingbok.services.skos import is_non_concept_uri

    fake_entity = {"claims": {"P31": [{"mainsnak": {"snaktype": "value", "datavalue": {"value": {"id": "Q2095"}}}}]}}
    with patch("tingbok.services.skos._fetch_wikidata_entity_by_qid", return_value=fake_entity):
        # _batch_fetch_p279/_batch_fetch_p31 return an empty set on network error, so an
        # empty frozenset() faithfully simulates the P279 fetch failing.
        with patch("tingbok.services.skos._batch_fetch_p279", return_value=frozenset()):
            with patch("tingbok.services.skos._batch_fetch_p31", return_value=frozenset()):
                result = is_non_concept_uri("https://www.wikidata.org/entity/Q7802")

    assert result is False


def test_is_non_concept_uri_unsupported_source_returns_none() -> None:
    from tingbok.services.skos import is_non_concept_uri

    assert is_non_concept_uri("https://aims.fao.org/aos/agrovoc/c_12345") is None
    assert is_non_concept_uri("off:en:some-category") is None


def test_is_non_concept_uri_stores_result_in_cache(tmp_path: Path) -> None:
    """A definitive True/False result should be written to the SKOS cache."""
    from tingbok.services.skos import _get_cache_path, is_non_concept_uri

    uri = "https://dbpedia.org/resource/Bread"
    response_data = _dbpedia_data_response("Bread", ["http://dbpedia.org/ontology/Food"])

    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.return_value = response_data
        result = is_non_concept_uri(uri, cache_dir=tmp_path)

    assert result is False

    import hashlib

    cache_key = f"type_check:{hashlib.md5(uri.encode()).hexdigest()[:16]}"  # noqa: S324
    cache_path = _get_cache_path(tmp_path, cache_key)
    assert cache_path.exists(), "Result should be stored in cache"


def test_is_non_concept_uri_uses_cache_on_hit(tmp_path: Path) -> None:
    """A cached result should be returned without making any network call."""
    from tingbok.services.skos import _get_cache_path, _save_to_cache, is_non_concept_uri

    uri = "https://dbpedia.org/resource/Bread"

    import hashlib

    cache_key = f"type_check:{hashlib.md5(uri.encode()).hexdigest()[:16]}"  # noqa: S324
    cache_path = _get_cache_path(tmp_path, cache_key)
    _save_to_cache(cache_path, {"uri": uri, "is_non_concept": False}, cache_key=cache_key)

    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        result = is_non_concept_uri(uri, cache_dir=tmp_path)
        mock_sess.assert_not_called()

    assert result is False


def test_is_non_concept_uri_does_not_cache_network_errors(tmp_path: Path) -> None:
    """None (network error) should not be written to the cache."""
    import niquests

    from tingbok.services.skos import is_non_concept_uri

    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.side_effect = niquests.exceptions.RequestException("timeout")
        result = is_non_concept_uri("https://dbpedia.org/resource/Bread", cache_dir=tmp_path)

    assert result is None
    assert list(tmp_path.rglob("*.json")) == [], "Nothing should be cached on network error"


def test_lookup_wikidata_filters_political_state_via_p31_chain(tmp_path: Path) -> None:
    """Wikidata Q7275 (state) must be rejected via its P31-of-P31 chain reaching Q33104129."""
    from tingbok.services.skos import _lookup_wikidata

    search_response = {
        "search": [
            {"id": "Q7275", "label": "state", "description": "organised community living under a system of government"}
        ]
    }
    # P31 = Q211606 (social structure) — not in direct blocklist, no P625
    entity_response = _make_wikidata_entity_response("Q7275", p31_qids=["Q211606"], has_coordinate=False)

    responses = iter([search_response, entity_response])

    with patch("tingbok.services.skos.niquests.Session") as mock_sess:
        sess = mock_sess.return_value.__enter__.return_value
        sess.get.return_value.raise_for_status.return_value = None
        sess.get.return_value.json.side_effect = lambda: next(responses)
        # P279 of Q211606 does not hit the ancestor list; P31 of Q211606 does
        with patch("tingbok.services.skos._batch_fetch_p279", return_value=frozenset()):
            with patch("tingbok.services.skos._batch_fetch_p31", return_value=frozenset({"Q33104129"})):
                result, failed = _lookup_wikidata("state", "en")

    assert not failed
    assert result is None, "Political state entity must be filtered out via P31-of-P31 chain"


def test_is_non_concept_uri_wikidata_political_state_blocked_via_p31_chain() -> None:
    """is_non_concept_uri rejects entities whose P31's P31 is Q33104129 (sociological concept)."""
    from tingbok.services.skos import is_non_concept_uri

    fake_entity = {"claims": {"P31": [{"mainsnak": {"snaktype": "value", "datavalue": {"value": {"id": "Q211606"}}}}]}}
    with patch("tingbok.services.skos._fetch_wikidata_entity_by_qid", return_value=fake_entity):
        with patch("tingbok.services.skos._batch_fetch_p279", return_value=frozenset()):
            with patch("tingbok.services.skos._batch_fetch_p31", return_value=frozenset({"Q33104129"})):
                result = is_non_concept_uri("https://www.wikidata.org/entity/Q7275")

    assert result is True


# ---------------------------------------------------------------------------
# Background refresh: OFF entries and failures must not spin the loop
# ---------------------------------------------------------------------------


def _write_off_cache_entry(cache_dir: Path, label: str, cached_at: float) -> Path:
    """Write an OFF concept cache file exactly as services/off.py does: no _cache_key."""
    cache_path = _get_cache_path(cache_dir, f"concept:off:en:{label}")
    cache_path.write_text(
        json.dumps({"uri": f"off:en:{label}", "prefLabel": label, "source": "off", "_cached_at": cached_at})
    )
    return cache_path


def test_refresh_entry_refreshes_off_concept_from_local_taxonomy(tmp_path: Path) -> None:
    """A real OFF cache entry is re-derived from the taxonomy, not sent to a SKOS endpoint.

    Regression: the refresh inferred the key concept:off:en:<label> from the
    filename and handed "off" to _upstream_lookup, which only knows the SKOS
    sources.  It logged "Unknown SKOS source: off" and failed, forever.
    """
    import tingbok.services.skos as skos_module

    cache_path = _write_off_cache_entry(tmp_path, "fibreglass", cached_at=1.0)
    fresh = {"uri": "off:en:fibre-glass", "prefLabel": "Fibreglass", "source": "off", "broader": []}
    with (
        patch("tingbok.services.off._get_taxonomy", return_value=object()),
        patch("tingbok.services.off.lookup_concept", return_value=fresh) as off_lookup,
        patch.object(skos_module.logger, "warning") as warn,
    ):
        assert _refresh_entry(cache_path, tmp_path) is True
    off_lookup.assert_called_once_with("fibreglass", "en")
    warn.assert_not_called()
    data = json.loads(cache_path.read_text())
    assert data["prefLabel"] == "Fibreglass"
    assert data["_cached_at"] > 1.0


def test_refresh_entry_keeps_off_entry_when_taxonomy_unavailable(tmp_path: Path) -> None:
    """No taxonomy is a transient failure: the cached concept must not be overwritten."""
    cache_path = _write_off_cache_entry(tmp_path, "fibreglass", cached_at=1.0)
    with patch("tingbok.services.off._get_taxonomy", return_value=None):
        assert _refresh_entry(cache_path, tmp_path) is False
    assert json.loads(cache_path.read_text())["uri"] == "off:en:fibreglass"


def test_find_oldest_cache_entry_skips_entries_waiting_to_retry(tmp_path: Path) -> None:
    """An entry whose last refresh failed is passed over until its retry time."""
    from tingbok.services.skos import _mark_refresh_failed

    old = _write_off_cache_entry(tmp_path, "a", cached_at=1.0)
    newer = _write_off_cache_entry(tmp_path, "b", cached_at=2.0)
    _mark_refresh_failed(old)
    result = _find_oldest_cache_entry(tmp_path)
    assert result is not None
    assert result[0] == newer


def test_mark_refresh_failed_backs_off_per_entry_and_keeps_the_data(tmp_path: Path) -> None:
    """Recorded in the file, so it survives a restart; each failure doubles the wait.

    Kept in memory for a fixed 4 hours, more than a couple of dozen entries that
    can never be refreshed filled the window and starved the healthy ones.
    """
    from tingbok.services.skos import TRANSIENT_TTL_SECONDS, _mark_refresh_failed

    path = _write_off_cache_entry(tmp_path, "a", cached_at=1.0)
    _mark_refresh_failed(path)
    first = json.loads(path.read_text())
    _mark_refresh_failed(path)
    second = json.loads(path.read_text())
    assert second["_refresh_failures"] == 2  # noqa: PLR2004
    assert first["_refresh_retry_after"] == pytest.approx(time.time() + TRANSIENT_TTL_SECONDS, abs=5)
    assert second["_refresh_retry_after"] == pytest.approx(time.time() + 2 * TRANSIENT_TTL_SECONDS, abs=5)
    assert second["uri"] == "off:en:a"
    assert second["_cached_at"] == 1.0


def test_successful_refresh_clears_the_failure_record(tmp_path: Path) -> None:
    from tingbok.services.skos import _mark_refresh_failed

    path = _write_off_cache_entry(tmp_path, "a", cached_at=1.0)
    _mark_refresh_failed(path)
    _save_to_cache(path, {"uri": "off:en:a"}, cache_key="concept:off:en:a")
    data = json.loads(path.read_text())
    assert "_refresh_failures" not in data
    assert "_refresh_retry_after" not in data


def test_refresh_backoff_is_capped_without_overflow() -> None:
    """2.0 ** n overflows at n = 1024, which would kill the background task."""
    from tingbok.services.skos import _REFRESH_BACKOFF_MAX, _refresh_backoff

    assert _refresh_backoff(1) == 2.0  # noqa: PLR2004
    assert _refresh_backoff(5000) == _REFRESH_BACKOFF_MAX


@pytest.mark.anyio
async def test_cache_refresh_loop_does_not_spin_on_failures(tmp_path: Path) -> None:
    """A failed refresh neither retries the same entry at once nor loops without sleeping.

    Regression: the loop always took the oldest entry, a failure left it the
    oldest, and a stale entry means no sleep, so it spun on one entry and
    re-read the whole cache directory each time (41 000 warnings in 3 hours).
    Hammering an upstream that answers 429 the same way is no better.
    """
    import tingbok.services.skos as skos_module

    a = _write_off_cache_entry(tmp_path, "a", cached_at=1.0)
    b = _write_off_cache_entry(tmp_path, "b", cached_at=2.0)
    refreshed: list[Path] = []
    sleeps: list[float] = []

    class _Stop(Exception):
        pass

    async def fake_sleep(secs: float) -> None:
        sleeps.append(secs)
        if len(sleeps) >= 3:  # noqa: PLR2004
            raise _Stop

    def fake_refresh(path: Path, cache_dir: Path) -> bool:
        refreshed.append(path)
        if len(refreshed) > 10:  # noqa: PLR2004
            raise _Stop  # spinning: refreshing again without ever sleeping
        return False

    with (
        patch.object(skos_module, "_refresh_entry", side_effect=fake_refresh),
        patch("asyncio.sleep", side_effect=fake_sleep),
        pytest.raises(_Stop),
    ):
        await skos_module.cache_refresh_loop(tmp_path, max_age_seconds=10.0)

    assert refreshed[:2] == [a, b]
    assert json.loads(a.read_text())["_refresh_failures"] == 1
    assert len(sleeps) == 3, f"spun through {len(refreshed)} refreshes without sleeping"  # noqa: PLR2004
    assert all(s > 0 for s in sleeps)
    assert sleeps[1] > sleeps[0], "consecutive failures back off"


# ---------------------------------------------------------------------------
# Wikidata rate limiting
# ---------------------------------------------------------------------------


class _FakeResponse:
    def __init__(self, status: int, headers: dict | None = None, payload: dict | None = None) -> None:
        self.status_code = status
        self.headers = headers or {}
        self._payload = payload or {}
        self.text = json.dumps(self._payload)

    def json(self) -> dict:
        return self._payload

    def raise_for_status(self) -> None:
        import niquests

        if self.status_code >= 400:  # noqa: PLR2004
            raise niquests.exceptions.HTTPError(f"{self.status_code} Client Error", response=self)


@pytest.fixture
def _reset_wikidata_cooldown():
    import tingbok.services.skos as skos_module

    skos_module._wikidata_blocked_until = 0.0
    yield
    skos_module._wikidata_blocked_until = 0.0


@pytest.mark.usefixtures("_reset_wikidata_cooldown")
def test_wikidata_429_is_transient_and_starts_a_cooldown() -> None:
    """A 429 is not cached as "no labels", and later calls do not hit Wikidata until Retry-After."""
    import tingbok.services.skos as skos_module

    calls: list[str] = []

    def fake_get(self, url, **kwargs):
        calls.append(url)
        return _FakeResponse(429, headers={"Retry-After": "120"})

    with patch("niquests.Session.get", fake_get):
        assert skos_module._get_wikidata_labels("http://www.wikidata.org/entity/Q1", ["en"]) is None
        assert skos_module._lookup_wikidata("potatoes", "en") == (None, True)
    assert len(calls) == 1, "the second call must be refused locally during the cooldown"
    assert skos_module._wikidata_blocked_until == pytest.approx(time.time() + 120, abs=5)


@pytest.mark.usefixtures("_reset_wikidata_cooldown")
def test_wikidata_requests_carry_a_user_agent() -> None:
    """Wikimedia throttles clients without a descriptive User-Agent."""
    import tingbok.services.skos as skos_module

    seen: list[dict] = []

    def fake_get(self, url, **kwargs):
        seen.append(kwargs.get("headers") or {})
        return _FakeResponse(200, payload={})

    with patch("niquests.Session.get", fake_get):
        skos_module._get_wikidata_labels("http://www.wikidata.org/entity/Q1", ["en"])
        skos_module._get_wikidata_alt_labels("http://www.wikidata.org/entity/Q1", ["en"])
    assert seen
    assert all("tingbok" in h.get("User-Agent", "") for h in seen)


# ---------------------------------------------------------------------------
# Wikidata failures must never be cached as answers
# ---------------------------------------------------------------------------


def _rate_limited(*args, **kwargs):
    import tingbok.services.skos as skos_module

    raise skos_module.WikidataRateLimited("cooling down")


def test_wikidata_description_failure_is_not_cached(tmp_path: Path) -> None:
    """A rate-limited description fetch returns None but caches nothing.

    Regression: the None was cached as "no description" for the full TTL, and
    during a cooldown every request fails locally at once, so the refresh loop
    could blank out descriptions in bulk.
    """
    import tingbok.services.skos as skos_module

    uri = "http://www.wikidata.org/entity/Q1"
    with patch.object(skos_module, "_wikidata_get", side_effect=_rate_limited):
        assert get_description(uri, "wikidata", "en", tmp_path) is None
    assert list(tmp_path.glob("description_*.json")) == []


def test_refresh_keeps_description_when_wikidata_fails(tmp_path: Path) -> None:
    import tingbok.services.skos as skos_module

    uri = "http://www.wikidata.org/entity/Q1"
    key = "description:wikidata:" + __import__("hashlib").md5(uri.encode()).hexdigest()[:16]  # noqa: S324
    path = _get_cache_path(tmp_path, key)
    _save_to_cache(path, {"uri": uri, "source": "wikidata", "lang": "en", "description": "The universe"}, cache_key=key)
    with patch.object(skos_module, "_wikidata_get", side_effect=_rate_limited):
        assert _refresh_entry(path, tmp_path) is False
    assert json.loads(path.read_text())["description"] == "The universe"


def _wikidata_fake(fail_on: str):
    """_wikidata_get stand-in: a search hit and an entity with P31/P279, failing on *fail_on*."""
    import tingbok.services.skos as skos_module

    entity = {
        "claims": {
            "P31": [{"mainsnak": {"snaktype": "value", "datavalue": {"value": {"id": "Q2"}}}}],
            "P279": [{"mainsnak": {"snaktype": "value", "datavalue": {"value": {"id": "Q3"}}}}],
        }
    }

    def fake(url, *, params=None, headers=None):
        params = params or {}
        if params.get("action") == "wbsearchentities":
            step = "search"
            payload = {"search": [{"id": "Q1", "label": "potatoes", "description": "tuber"}]}
        elif params.get("props") == "labels":
            step = "broader-labels"
            payload = {"entities": {"Q3": {"labels": {"en": {"value": "vegetable"}}}}}
        elif params.get("ids") == "Q1":
            step = "entity"
            payload = {"entities": {"Q1": entity}}
        else:
            step = "p31-batch"
            payload = {"entities": {}}
        if step == fail_on:
            raise skos_module.WikidataRateLimited("cooling down")
        return type("R", (), {"json": lambda self: payload, "text": json.dumps(payload), "status_code": 200})()

    return fake


@pytest.mark.parametrize("fail_on", ["p31-batch", "broader-labels"])
def test_wikidata_lookup_is_transient_when_a_secondary_fetch_fails(fail_on: str) -> None:
    """Without the P31 filter or the broader labels the concept must not be cached.

    Regression: a failed P31 batch read as "not blocked", and failed broader
    labels became blank labels, both cached for 60 days.
    """
    import tingbok.services.skos as skos_module

    with patch.object(skos_module, "_wikidata_get", side_effect=_wikidata_fake(fail_on)):
        assert skos_module._lookup_wikidata("potatoes", "en") == (None, True)


def test_wikidata_lookup_succeeds_when_nothing_fails() -> None:
    import tingbok.services.skos as skos_module

    with patch.object(skos_module, "_wikidata_get", side_effect=_wikidata_fake("nothing")):
        concept, failed = skos_module._lookup_wikidata("potatoes", "en")
    assert failed is False
    assert concept is not None
    assert concept["broader"] == [{"uri": "http://www.wikidata.org/entity/Q3", "label": "vegetable"}]


def test_is_non_concept_uri_undetermined_when_p31_batch_fails(tmp_path: Path) -> None:
    import tingbok.services.skos as skos_module

    entity = {"claims": {"P31": [{"mainsnak": {"snaktype": "value", "datavalue": {"value": {"id": "Q2"}}}}]}}
    with (
        patch.object(skos_module, "_fetch_wikidata_entity_by_qid", return_value=entity),
        patch.object(skos_module, "_wikidata_get", side_effect=_rate_limited),
    ):
        assert skos_module.is_non_concept_uri("http://www.wikidata.org/entity/Q1", tmp_path) is None
    assert list(tmp_path.glob("type_check_*.json")) == []


# ---------------------------------------------------------------------------
# Cache files are replaced, not rewritten in place: a file left owned by
# another user (e.g. root running a CLI command) must not wedge the service.
# ---------------------------------------------------------------------------

_skip_as_root = pytest.mark.skipif(__import__("os").geteuid() == 0, reason="root ignores file modes")


@_skip_as_root
def test_save_to_cache_replaces_a_file_it_cannot_write(tmp_path: Path) -> None:
    import json

    from tingbok.services import skos as skos_service

    path = tmp_path / "entry.json"
    path.write_text(json.dumps({"uri": "x", "_cached_at": 1.0}))
    path.chmod(0o444)
    skos_service._save_to_cache(path, {"uri": "x"}, cache_key="concept:wikidata:en:x")
    assert json.loads(path.read_text())["_cached_at"] > 1.0


@_skip_as_root
def test_mark_refresh_failed_replaces_a_file_it_cannot_write(tmp_path: Path) -> None:
    import json

    from tingbok.services import skos as skos_service

    path = tmp_path / "entry.json"
    path.write_text(json.dumps({"uri": "x", "_cached_at": 1.0}))
    path.chmod(0o444)
    skos_service._mark_refresh_failed(path)
    assert json.loads(path.read_text())["_refresh_failures"] == 1


@_skip_as_root
def test_not_found_cache_replaces_a_file_it_cannot_write(tmp_path: Path) -> None:
    from tingbok.services import skos as skos_service

    nf = skos_service._get_not_found_cache_path(tmp_path)
    nf.write_text('{"entries": {}}')
    nf.chmod(0o444)
    skos_service._add_to_not_found_cache(tmp_path, "concept:wikidata:en:x")
    assert skos_service._is_in_not_found_cache(tmp_path, "concept:wikidata:en:x")


@_skip_as_root
def test_load_from_cache_stamps_a_file_it_cannot_write(tmp_path: Path) -> None:
    import json

    from tingbok.services import skos as skos_service

    path = tmp_path / "entry.json"
    path.write_text(json.dumps({"uri": "x", "_cached_at": 1.0}))
    path.chmod(0o444)
    assert skos_service._load_from_cache(path) is not None
    assert "_last_accessed" in json.loads(path.read_text())


def test_refresh_entry_fails_when_the_write_fails(tmp_path: Path) -> None:
    """A refresh that cannot be saved is a failure, so the loop backs off instead of spinning."""
    import json

    from tingbok.services import skos as skos_service

    path = tmp_path / "entry.json"
    path.write_text(json.dumps({"uri": "x", "_cache_key": "concept:wikidata:en:milk", "_cached_at": 1.0}))
    with (
        patch("tingbok.services.skos._upstream_lookup", return_value=({"uri": "y"}, False)),
        patch("tingbok.services.skos.write_atomically", side_effect=PermissionError("read-only dir")),
    ):
        assert skos_service._refresh_entry(path, tmp_path) is False


def test_load_from_cache_skips_a_recent_access_stamp(tmp_path: Path) -> None:
    """A hit only rewrites the file when the last stamp is over a day old."""
    import json

    from tingbok.services import skos as skos_service

    path = tmp_path / "entry.json"
    path.write_text(json.dumps({"uri": "x", "_cached_at": 1.0, "_last_accessed": time.time() - 3600}))
    with patch("tingbok.services.skos.write_atomically") as write:
        assert skos_service._load_from_cache(path) is not None
    write.assert_not_called()

    path.write_text(json.dumps({"uri": "x", "_cached_at": 1.0, "_last_accessed": time.time() - 2 * 86400}))
    with patch("tingbok.services.skos.write_atomically") as write:
        skos_service._load_from_cache(path)
    write.assert_called_once()


# ---------------------------------------------------------------------------
# get_labels: the cache entry belongs to the URI, not to one caller's languages
# ---------------------------------------------------------------------------

_LANG_URI = "http://www.wikidata.org/entity/Q99000010"
_LANG_ALL = {"en": "Plant drinks", "de": "Pflanzengetränke", "nb": "Plantedrikker"}


def _upstream_in(labels: dict[str, str]):
    """An ``_upstream_get_labels`` fake that, like the real fetchers, keeps only the languages asked for."""

    def _fake(uri: str, source: str, languages: list[str]) -> dict[str, str]:
        return {lang: labels[lang] for lang in languages if lang in labels}

    return _fake


def test_get_labels_english_only_call_does_not_hide_other_languages(tmp_path: Path) -> None:
    """``get_labels(['en'])`` must not leave a cache entry that answers every later call with English only."""
    with patch("tingbok.services.skos._upstream_get_labels", side_effect=_upstream_in(_LANG_ALL)):
        assert get_labels(_LANG_URI, ["en"], "wikidata", tmp_path) == {"en": "Plant drinks"}
        assert get_labels(_LANG_URI, ["de", "en"], "wikidata", tmp_path) == {
            "de": "Pflanzengetränke",
            "en": "Plant drinks",
        }


def test_get_labels_heals_an_entry_cached_for_fewer_languages(tmp_path: Path) -> None:
    """An entry written before the languages were recorded is fetched again for a language it lacks, once."""
    _write_labels_cache(tmp_path, _LANG_URI, "wikidata", {"en": "Plant drinks"})
    upstream = _upstream_in(_LANG_ALL)
    with patch("tingbok.services.skos._upstream_get_labels", side_effect=upstream) as mock_upstream:
        assert get_labels(_LANG_URI, ["de", "en"], "wikidata", tmp_path)["de"] == "Pflanzengetränke"
        assert get_labels(_LANG_URI, ["de", "en"], "wikidata", tmp_path)["de"] == "Pflanzengetränke"
    assert mock_upstream.call_count == 1


def test_get_labels_remembers_a_language_upstream_lacks(tmp_path: Path) -> None:
    """A language asked for and missing upstream is not fetched again on every call."""
    with patch("tingbok.services.skos._upstream_get_labels", side_effect=_upstream_in(_LANG_ALL)) as mock_upstream:
        assert get_labels(_LANG_URI, ["fi", "en"], "wikidata", tmp_path) == {"en": "Plant drinks"}
        assert get_labels(_LANG_URI, ["fi", "en"], "wikidata", tmp_path) == {"en": "Plant drinks"}
    assert mock_upstream.call_count == 1


def test_get_labels_transient_failure_falls_back_to_cached_languages(tmp_path: Path) -> None:
    """When upstream fails while completing an entry, the languages already cached are still answered."""
    _write_labels_cache(tmp_path, _LANG_URI, "wikidata", {"en": "Plant drinks"})
    with patch("tingbok.services.skos._upstream_get_labels", return_value=None):
        assert get_labels(_LANG_URI, ["de", "en"], "wikidata", tmp_path) == {"en": "Plant drinks"}
    with patch("tingbok.services.skos._upstream_get_labels", side_effect=_upstream_in(_LANG_ALL)):
        assert get_labels(_LANG_URI, ["de", "en"], "wikidata", tmp_path)["de"] == "Pflanzengetränke"


def test_refresh_entry_labels_refetches_every_language_asked_for(tmp_path: Path) -> None:
    """The refresher re-fetches the languages the entry was asked for, not only those upstream had."""
    with patch("tingbok.services.skos._upstream_get_labels", side_effect=_upstream_in(_LANG_ALL)):
        get_labels(_LANG_URI, ["fi", "en"], "wikidata", tmp_path)
    cache_path = next(tmp_path.glob("labels_*.json"))
    with patch("tingbok.services.skos._upstream_get_labels", return_value={"en": "Plant drinks"}) as mock_upstream:
        assert _refresh_entry(cache_path, tmp_path) is True
    assert sorted(mock_upstream.call_args.args[2]) == ["en", "fi"]
    with patch("tingbok.services.skos._upstream_get_labels") as mock_upstream:
        get_labels(_LANG_URI, ["fi", "en"], "wikidata", tmp_path)
    mock_upstream.assert_not_called()


@pytest.mark.parametrize(
    "upper_label",
    [
        "product",
        "artificial object",
        "heritage",
        "specialized object",
        "particular",
        "collective entity",
        "non-conscious thing",
        "movable property",
        "Agent",
        "Representation",
        "natural geographic object",
        # The classes just below those, which surfaced as roots once they
        # were cut
        "appurtenance",
        "artificial physical object",
        "material artifact",
        "cultural artifact",
        "information object",
        "cultural heritage",
        "collective agent",
        "person or organization",
        "group or class of physical objects",
        "group or class of beings",
        "endurant",
        "perdurant",
        "independent entity",
        "semi-abstract entity or generically dependent continuant",
        "manufactured good",
        "manufactured product",
        "final product",
        "goods and services",
    ],
)
def test_hierarchy_cuts_wikidata_upper_ontology_stubs(tmp_path: Path, upper_label: str) -> None:
    """Wikidata upper-ontology classes are dead-ends, so they never become root stubs.

    A real inventory got each of these back as a top-level category: an
    intermediate node of a Wikidata path, nothing an inventory files things
    under.  The path is cut below it instead.
    """
    root = {"uri": "http://www.wikidata.org/entity/Q_up", "prefLabel": upper_label, "source": "wikidata", "broader": []}
    game = {
        "uri": "http://www.wikidata.org/entity/Q_game",
        "prefLabel": "tabletop game",
        "source": "wikidata",
        "broader": [{"uri": "http://www.wikidata.org/entity/Q_up", "label": upper_label}],
    }
    _write_concept_cache(tmp_path, upper_label, "en", "wikidata", root)
    _write_concept_cache(tmp_path, "tabletop game", "en", "wikidata", game)

    paths, found, uri_map = build_hierarchy_paths("tabletop game", "en", "wikidata", tmp_path)
    assert found is True
    assert paths == ["tabletop_game"]


def test_not_found_entries_from_parallel_lookups_are_all_kept(tmp_path: Path) -> None:
    """One lookup asks several sources in parallel threads, and all write to one file."""
    from concurrent.futures import ThreadPoolExecutor

    keys = [f"concept:agrovoc:en:label{i}" for i in range(40)]
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda key: _add_to_not_found_cache(tmp_path, key), keys))
    assert [key for key in keys if not _is_in_not_found_cache(tmp_path, key)] == []
