"""Why Spark beats MapReduce on iterative jobs: a measured, single-machine illustration.

The job is k-means clustering of trip start points: 10 iterations over the same data.

* MapReduce style: every iteration is a separate job. It reads its input from disk (parsing
  CSV text), computes, and writes its output back to disk for the next job to read.
* Spark style: read and parse once, keep the parsed data in memory (cache), iterate.

On a real cluster the gap is bigger still, because "disk" is replicated HDFS over a network.
"""

from __future__ import annotations

import time
from pathlib import Path

import numpy as np


def make_points(n: int = 200_000, seed: int = 1) -> np.ndarray:
    rng = np.random.default_rng(seed)
    centres = rng.uniform(0, 100, size=(5, 2))
    return np.vstack([c + rng.normal(0, 4, size=(n // 5, 2)) for c in centres])


def _step(points: np.ndarray, centres: np.ndarray) -> np.ndarray:
    d = ((points[:, None, :] - centres[None, :, :]) ** 2).sum(axis=2)
    nearest = d.argmin(axis=1)
    return np.array([points[nearest == k].mean(axis=0) if (nearest == k).any() else centres[k]
                     for k in range(len(centres))])


def mapreduce_style(points_csv: Path, iterations: int, k: int = 5, work: Path | None = None) -> tuple[float, list[float]]:
    work = work or points_csv.parent
    centres = np.loadtxt(points_csv, delimiter=",", max_rows=k)
    per_iter = []
    for i in range(iterations):
        t = time.perf_counter()
        points = np.loadtxt(points_csv, delimiter=",")              # read + parse from disk, every time
        centres = _step(points, centres)
        out = work / f"centres_iter{i}.csv"
        np.savetxt(out, centres, delimiter=",")                     # write the result back to disk
        centres = np.loadtxt(out, delimiter=",")                    # the next job reads it from disk
        per_iter.append(time.perf_counter() - t)
    return sum(per_iter), per_iter


def spark_style(points_csv: Path, iterations: int, k: int = 5) -> tuple[float, list[float]]:
    t0 = time.perf_counter()
    points = np.loadtxt(points_csv, delimiter=",")                  # read + parse once, then cache
    load = time.perf_counter() - t0
    centres = points[:k].copy()
    per_iter = []
    for _ in range(iterations):
        t = time.perf_counter()
        centres = _step(points, centres)
        per_iter.append(time.perf_counter() - t)
    per_iter[0] += load
    return sum(per_iter), per_iter
