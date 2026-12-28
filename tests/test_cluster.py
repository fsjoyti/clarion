"""Tests for the pure union-find clusterer: determinism, transitivity, and partition shape."""

from __future__ import annotations

import math
from typing import Any

import pytest

from clarion.grouping.cluster import cluster_by_similarity, cosine_similarity

EPSILON = 1e-9


def assert_exact_partition(clusters: list[list[str]], keys: set[str]) -> None:
    """Assert clusters are a disjoint cover of keys: no missing, duplicate, or unknown keys."""
    flat = [key for cluster in clusters for key in cluster]
    assert len(flat) == len(set(flat)), "a key appears in more than one cluster"
    assert set(flat) == keys, "clusters must cover exactly the input keys"
    assert all(len(cluster) >= 1 for cluster in clusters), "empty clusters are not allowed"


def test_empty_input_raises_value_error() -> None:
    with pytest.raises(ValueError):
        cluster_by_similarity({})


def test_mismatched_dimensions_raise_value_error() -> None:
    with pytest.raises(ValueError, match="dimension"):
        cluster_by_similarity({"a": [1.0, 0.0], "b": [1.0, 0.0, 0.0]})


def test_single_item_yields_one_singleton_cluster() -> None:
    clusters = cluster_by_similarity({"a": [1.0, 0.0, 0.0]})
    assert clusters == [["a"]]


def test_identical_vectors_form_one_cluster() -> None:
    vector = [0.5, 0.5, 0.0]
    clusters = cluster_by_similarity({"a": vector, "b": list(vector)})
    assert clusters == [["a", "b"]]
    assert cosine_similarity(vector, vector) == pytest.approx(1.0)


def test_orthogonal_vectors_stay_apart() -> None:
    clusters = cluster_by_similarity({"a": [1.0, 0.0], "b": [0.0, 1.0]})
    assert clusters == [["a"], ["b"]]


def test_transitive_chain_merges_via_union_find() -> None:
    # A~B (60 deg), B~C (60 deg), but A!~C (120 deg): only transitivity joins all three.
    items = {
        "a": [1.0, 0.0],
        "b": [math.cos(math.pi / 3), math.sin(math.pi / 3)],
        "c": [math.cos(2 * math.pi / 3), math.sin(2 * math.pi / 3)],
    }
    assert cosine_similarity(items["a"], items["b"]) == pytest.approx(0.5)
    assert cosine_similarity(items["a"], items["c"]) == pytest.approx(-0.5)
    clusters = cluster_by_similarity(items, threshold=0.4)
    assert clusters == [["a", "b", "c"]]


def test_threshold_boundary_includes_equal_and_excludes_below() -> None:
    items = {"a": [1.0, 0.0], "b": [math.cos(0.1), math.sin(0.1)]}
    exact = cosine_similarity(items["a"], items["b"])
    assert cluster_by_similarity(items, threshold=exact) == [["a", "b"]]
    assert cluster_by_similarity(items, threshold=exact + EPSILON) == [["a"], ["b"]]


def test_zero_norm_vector_has_zero_similarity_and_stays_alone() -> None:
    assert cosine_similarity([0.0, 0.0, 0.0], [1.0, 2.0, 3.0]) == 0.0
    clusters = cluster_by_similarity({"z": [0.0, 0.0], "a": [1.0, 0.0]})
    assert clusters == [["a"], ["z"]]


def test_output_is_deterministic_across_runs_and_insertion_orders() -> None:
    items = {
        "a": [1.0, 0.0, 0.0],
        "b": [0.99, 0.1, 0.0],
        "c": [0.0, 0.0, 1.0],
        "d": [0.0, 1.0, 0.0],
    }
    first = cluster_by_similarity(items)
    second = cluster_by_similarity(dict(reversed(list(items.items()))))
    assert first == second
    # sorted by (size desc, first key asc)
    assert first == [["a", "b"], ["c"], ["d"]]


def test_fixture_clusters_cover_every_key_exactly_once(load_fixture: Any) -> None:
    fixture = load_fixture("grouping/stories_with_vectors.json")
    vectors = {key: [float(v) for v in vec] for key, vec in fixture["vectors"].items()}
    clusters = cluster_by_similarity(vectors)
    assert_exact_partition(clusters, set(vectors))


@pytest.mark.parametrize(
    "bad_clusters",
    [
        [["a", "b"], ["b"]],  # duplicated key, missing "c"
        [["a", "b"], ["c", "d"]],  # unknown key "d"
        [["a", "b", "c"], []],  # empty cluster
    ],
)
def test_partition_helper_rejects_malformed_memberships(bad_clusters: list[list[str]]) -> None:
    with pytest.raises(AssertionError):
        assert_exact_partition(bad_clusters, {"a", "b", "c"})
