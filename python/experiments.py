"""Small, measured experiments behind the web pages. Run after run_pipeline.py.

    python experiments.py           # prints the results
    python experiments.py --json

1. MapReduce: word count traced step by step; revenue per route with and without a combiner;
   skew on a hot key, and salting.
2. Engines: an iterative job, MapReduce style (disk between iterations) vs Spark style (in memory).
3. Ingestion: how a log spreads keys over partitions, and what extra consumers do.
4. File formats: the silver table as CSV vs a columnar file; bytes read by two typical queries.
"""

from __future__ import annotations

import argparse
import json
import random
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

from minibigdata import colstore, iterative, jobs, mapreduce
from minibigdata.log import ConsumerGroup, Topic
from minibigdata.pipeline import Lake

ROOT = Path(__file__).resolve().parent.parent
LAKE = ROOT / "lake"


def silver_taps() -> pd.DataFrame:
    taps = Lake(LAKE).read("silver/taps")
    if taps.empty:
        raise SystemExit("No silver table yet: run `python run_pipeline.py` first.")
    taps["fare_cents"] = pd.to_numeric(taps["fare_cents"]).astype(int)
    return taps


def mapreduce_experiments(taps: pd.DataFrame) -> dict:
    # 1. The textbook word count, traced
    lines = ["big data big", "data tools"]
    _, wc_stats = mapreduce.run(mapreduce.split_evenly(lines, 2), jobs.wc_map, jobs.wc_reduce, num_reducers=2)
    trace = {
        "map": [list(jobs.wc_map(line)) for line in lines],
        "result": dict(mapreduce.run([lines], jobs.wc_map, jobs.wc_reduce, num_reducers=1)[0]),
    }

    # 2. Revenue per route over the week, 8 splits, 4 reducers: combiner or not
    records = taps[["tap_type", "route_id", "fare_cents"]].to_dict("records")
    splits = mapreduce.split_evenly(records, 8)
    res_plain, s_plain = mapreduce.run(splits, jobs.revenue_map, jobs.revenue_reduce, num_reducers=4)
    res_comb, s_comb = mapreduce.run(splits, jobs.revenue_map, jobs.revenue_reduce, combiner=jobs.revenue_combine, num_reducers=4)
    assert dict(res_plain) == dict(res_comb)

    # 3. Skew: counting taps by tap_type, a key with only two values, on 6 reducers
    random.seed(7)
    types = taps["tap_type"].tolist()
    tsplits = mapreduce.split_evenly(types, 8)
    plain, s_hot = mapreduce.run(tsplits, jobs.count_map, jobs.wc_reduce, num_reducers=6)
    salted, s_salt = mapreduce.run(tsplits, jobs.salted_map, jobs.wc_reduce, num_reducers=6)
    final, _ = mapreduce.run([salted], jobs.unsalt_map, jobs.wc_reduce, num_reducers=1)   # second, tiny job
    assert dict(final) == dict(plain)

    return {
        "wordcount": {"trace": trace, "map_output": wc_stats.map_output_records},
        "revenue": {
            "routes": {k: v for k, v in sorted(res_plain)},
            "without_combiner": {"map_output": s_plain.map_output_records, "shuffled": s_plain.shuffled_records,
                                 "per_reducer": s_plain.shuffle_records_per_reducer},
            "with_combiner": {"map_output": s_comb.map_output_records, "shuffled": s_comb.shuffled_records,
                              "per_reducer": s_comb.shuffle_records_per_reducer},
        },
        "skew": {
            "counts": dict(sorted(plain)), "salts": jobs.SALTS, "salted_keys": len(salted),
            "plain_per_reducer": s_hot.shuffle_records_per_reducer, "plain_skew": round(s_hot.skew, 2),
            "salted_per_reducer": s_salt.shuffle_records_per_reducer, "salted_skew": round(s_salt.skew, 2),
        },
    }


def engine_experiment(n_points: int = 200_000, iterations: int = 10) -> dict:
    with tempfile.TemporaryDirectory() as tmp:
        csv = Path(tmp) / "points.csv"
        np.savetxt(csv, iterative.make_points(n_points), delimiter=",", fmt="%.4f")
        mr_total, mr_iters = iterative.mapreduce_style(csv, iterations)
        sp_total, sp_iters = iterative.spark_style(csv, iterations)
    return {"points": n_points, "iterations": iterations,
            "mapreduce_seconds": [round(x, 3) for x in mr_iters], "spark_seconds": [round(x, 3) for x in sp_iters],
            "mapreduce_total": round(mr_total, 2), "spark_total": round(sp_total, 2),
            "speedup": round(mr_total / sp_total, 1)}


def ingestion_experiment(taps: pd.DataFrame) -> dict:
    topic = Topic("taps", partitions=6)
    for card in taps["card_id"]:
        topic.produce(card, None)
    groups = {}
    for n in (1, 3, 6, 8):
        g = ConsumerGroup(topic, f"g{n}", [f"c{i}" for i in range(n)])
        groups[n] = {m: ps for m, ps in g.assignment.items()}
    # a bad key choice: partition by route_id (12 keys) or by tap_type (2 keys)
    by_type = Topic("taps_by_type", partitions=6)
    for t in taps["tap_type"]:
        by_type.produce(t, None)
    return {"by_card": topic.end_offsets(), "by_tap_type": by_type.end_offsets(), "assignments": groups}


def format_experiment(taps: pd.DataFrame) -> dict:
    df = taps.sort_values("event_time").reset_index(drop=True)
    df = df[["tap_id", "card_id", "event_time", "arrival_time", "route_id", "stop_id", "tap_type",
             "device_id", "fare_cents", "event_date"]]
    with tempfile.TemporaryDirectory() as tmp:
        csv = Path(tmp) / "taps.csv"
        col = Path(tmp) / "taps.col"
        df.to_csv(csv, index=False)
        colstore.write_table(df, col, row_group_size=10_000)
        csv_bytes = csv.stat().st_size
        q1, s1 = colstore.read_table(col, columns=["fare_cents"], filters=[("route_id", "==", "R07")])
        q2, s2 = colstore.read_table(col, columns=["tap_id"], filters=[("event_date", "==", "2026-03-06")])
        _, s3 = colstore.read_table(col)
        footer = colstore.read_footer(col)
    col_sizes = {c: sum(rg["columns"][c]["length"] for rg in footer["row_groups"]) for c in footer["columns"]}
    return {
        "rows": len(df), "csv_bytes": csv_bytes, "columnar_bytes": s3.file_bytes, "row_groups": len(footer["row_groups"]),
        "column_bytes": col_sizes,
        "q1": {"sql": "SELECT AVG(fare_cents) FROM taps WHERE route_id = 'R07'", "answer": round(float(q1["fare_cents"].mean()), 1),
               "bytes_read": s1.bytes_read, "row_groups_read": s1.row_groups_read, "skipped": s1.row_groups_skipped, "groups_read": s1.groups_read},
        "q2": {"sql": "SELECT COUNT(*) FROM taps WHERE event_date = '2026-03-06'", "answer": len(q2),
               "bytes_read": s2.bytes_read, "row_groups_read": s2.row_groups_read, "skipped": s2.row_groups_skipped, "groups_read": s2.groups_read},
    }


def run() -> dict:
    taps = silver_taps()
    return {"mapreduce": mapreduce_experiments(taps), "engines": engine_experiment(),
            "ingestion": ingestion_experiment(taps), "formats": format_experiment(taps)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    r = run()
    if args.json:
        print(json.dumps(r, indent=2, default=str))
        return
    mr, en, ing, fm = r["mapreduce"], r["engines"], r["ingestion"], r["formats"]
    print("MAPREDUCE")
    print(f"  word count: {mr['wordcount']['trace']['result']}")
    a, b = mr["revenue"]["without_combiner"], mr["revenue"]["with_combiner"]
    print(f"  revenue per route: shuffled {a['shuffled']:,} records without a combiner, {b['shuffled']:,} with one")
    sk = mr["skew"]
    print(f"  taps by tap_type, 6 reducers: loads {sk['plain_per_reducer']} (skew {sk['plain_skew']}) -> "
          f"salted {sk['salted_per_reducer']} (skew {sk['salted_skew']})")
    print("ENGINES (k-means, {points:,} points, {iterations} iterations)".format(**en))
    print(f"  MapReduce style {en['mapreduce_total']} s | Spark style {en['spark_total']} s | {en['speedup']}x")
    print("INGESTION")
    print(f"  keyed by card_id: {ing['by_card']} | keyed by tap_type: {ing['by_tap_type']}")
    print("FILE FORMATS")
    print(f"  CSV {fm['csv_bytes'] / 1e6:.1f} MB vs columnar {fm['columnar_bytes'] / 1e6:.1f} MB ({fm['row_groups']} row groups)")
    for q in ("q1", "q2"):
        x = fm[q]
        print(f"  {x['sql']}: {x['bytes_read'] / 1e3:,.0f} KB read ({x['bytes_read'] / fm['csv_bytes']:.1%} of the CSV), "
              f"{x['skipped']} row groups skipped -> {x['answer']}")


if __name__ == "__main__":
    main()
