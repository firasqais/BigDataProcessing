"""A MapReduce engine in one file.

    results, stats = run(splits, mapper, reducer, combiner=None, num_reducers=3)

1. MAP      every split is processed independently: mapper(record) yields (key, value) pairs.
2. COMBINE  optional: a mini-reduce on each mapper's own output, before anything is sent.
3. PARTITION each key is sent to reducer hash(key) % R, so equal keys always meet.
4. SHUFFLE  every reducer receives, sorts and groups its keys. This is the expensive step:
            in a real cluster it's network traffic and disk.
5. REDUCE   reducer(key, values) yields the final (key, value) pairs.

The statistics show what a cluster would care about: how many records were shuffled,
and how evenly the reducers were loaded (skew).
"""

from __future__ import annotations

import hashlib
import time
from collections import defaultdict
from dataclasses import dataclass, field
from multiprocessing import Pool
from typing import Any, Callable, Iterable

Pair = tuple[Any, Any]


def hash_partition(key: Any, num_reducers: int) -> int:
    """The default partitioner: a stable hash of the key, modulo the number of reducers."""
    return int(hashlib.md5(str(key).encode()).hexdigest()[:8], 16) % num_reducers


@dataclass
class JobStats:
    map_input_records: int = 0
    map_output_records: int = 0
    combine_output_records: int = 0
    shuffle_records_per_reducer: list[int] = field(default_factory=list)
    keys_per_reducer: list[int] = field(default_factory=list)
    reduce_output_records: int = 0
    seconds: dict[str, float] = field(default_factory=dict)

    @property
    def shuffled_records(self) -> int:
        return sum(self.shuffle_records_per_reducer)

    @property
    def skew(self) -> float:
        """Busiest reducer's load divided by the average load (1.0 = perfectly even)."""
        loads = self.shuffle_records_per_reducer
        return max(loads) / (sum(loads) / len(loads)) if sum(loads) else 1.0


def _map_split(args) -> tuple[int, list[Pair], int]:
    split, mapper, combiner = args
    n_in, out = 0, []
    for record in split:
        n_in += 1
        out.extend(mapper(record))
    n_map = len(out)
    if combiner is not None:
        grouped: dict[Any, list] = defaultdict(list)
        for k, v in out:
            grouped[k].append(v)
        out = [pair for k, vs in grouped.items() for pair in combiner(k, vs)]
    return n_in, out, n_map


def run(splits: Iterable[Iterable], mapper: Callable[[Any], Iterable[Pair]],
        reducer: Callable[[Any, list], Iterable[Pair]], combiner: Callable[[Any, list], Iterable[Pair]] | None = None,
        num_reducers: int = 3, partitioner: Callable[[Any, int], int] = hash_partition,
        workers: int = 1) -> tuple[list[Pair], JobStats]:
    """Run a MapReduce job. With workers > 1 the map tasks run in parallel processes
    (the mapper and combiner must then be top-level functions, so they can be pickled)."""
    stats = JobStats()
    splits = [list(s) for s in splits]

    t = time.perf_counter()
    tasks = [(s, mapper, combiner) for s in splits]
    if workers > 1:
        with Pool(workers) as pool:
            mapped = pool.map(_map_split, tasks)
    else:
        mapped = [_map_split(task) for task in tasks]
    stats.seconds["map"] = time.perf_counter() - t
    for n_in, pairs, n_map in mapped:
        stats.map_input_records += n_in
        stats.map_output_records += n_map
        stats.combine_output_records += len(pairs)

    # Partition and shuffle: every pair goes to exactly one reducer
    t = time.perf_counter()
    inboxes: list[dict[Any, list]] = [defaultdict(list) for _ in range(num_reducers)]
    for _, pairs, _ in mapped:
        for k, v in pairs:
            inboxes[partitioner(k, num_reducers)][k].append(v)
    stats.shuffle_records_per_reducer = [sum(len(vs) for vs in box.values()) for box in inboxes]
    stats.keys_per_reducer = [len(box) for box in inboxes]
    stats.seconds["shuffle"] = time.perf_counter() - t

    # Reduce: each reducer processes its keys in sorted order
    t = time.perf_counter()
    results: list[Pair] = []
    for box in inboxes:
        for k in sorted(box, key=str):
            results.extend(reducer(k, box[k]))
    stats.reduce_output_records = len(results)
    stats.seconds["reduce"] = time.perf_counter() - t
    return results, stats


def split_evenly(records: list, n: int) -> list[list]:
    """Cut a list into n splits of (nearly) equal size, like HDFS blocks."""
    size = -(-len(records) // n)
    return [records[i:i + size] for i in range(0, len(records), size)]
