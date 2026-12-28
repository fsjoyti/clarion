"""Union-find over the cosine-similarity graph; pure, deterministic, no I/O."""

from __future__ import annotations

import math


def cosine_similarity(a: list[float], b: list[float]) -> float:
    """Cosine similarity without numpy so the clusterer stays dependency-free."""
    if len(a) != len(b):
        raise ValueError(f"vector dimensions differ: {len(a)} vs {len(b)}")
    dot = 0.0
    norm_a = 0.0
    norm_b = 0.0
    for x, y in zip(a, b, strict=True):
        dot += x * y
        norm_a += x * x
        norm_b += y * y
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return dot / (math.sqrt(norm_a) * math.sqrt(norm_b))


class _UnionFind:
    """Disjoint set with path compression and union by size for near-O(1) merges."""

    def __init__(self, keys: list[str]) -> None:
        self._parent: dict[str, str] = {key: key for key in keys}
        self._size: dict[str, int] = {key: 1 for key in keys}

    def find(self, key: str) -> str:
        root = key
        while self._parent[root] != root:
            root = self._parent[root]
        while self._parent[key] != root:  # path compression keeps reruns cheap
            self._parent[key], key = root, self._parent[key]
        return root

    def union(self, a: str, b: str) -> None:
        root_a = self.find(a)
        root_b = self.find(b)
        if root_a == root_b:
            return
        if self._size[root_a] < self._size[root_b]:
            root_a, root_b = root_b, root_a
        self._parent[root_b] = root_a
        self._size[root_a] += self._size[root_b]


def cluster_by_similarity(
    items: dict[str, list[float]],
    threshold: float = 0.82,
) -> list[list[str]]:
    """Group keys whose vectors are transitively similar so one event yields one group."""
    if not items:
        raise ValueError("cluster_by_similarity requires at least one item")
    dims = {key: len(vector) for key, vector in items.items()}
    if len(set(dims.values())) != 1:
        detail = ", ".join(f"{key}={dim}" for key, dim in sorted(dims.items()))
        raise ValueError(f"all vectors must share one dimension; got: {detail}")

    keys = sorted(items)
    uf = _UnionFind(keys)
    for i, key_a in enumerate(keys):
        vector_a = items[key_a]
        for key_b in keys[i + 1 :]:
            if cosine_similarity(vector_a, items[key_b]) >= threshold:
                uf.union(key_a, key_b)

    clusters: dict[str, list[str]] = {}
    for key in keys:
        clusters.setdefault(uf.find(key), []).append(key)
    # Deterministic order: biggest stories first, ties broken by first key.
    return sorted(clusters.values(), key=lambda cluster: (-len(cluster), cluster[0]))
