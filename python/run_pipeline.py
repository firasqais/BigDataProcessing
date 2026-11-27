"""Run the Harbour City Transit pipeline end to end, then break it on purpose.

    python generate_data.py          # once: creates ../data/raw and ../data/reference
    python run_pipeline.py           # ingest -> bronze -> silver -> gold, quality report, lineage
    python run_pipeline.py --json    # the same results as JSON (used by the tests and the web pages)

Then it replays three classic failures in separate scratch lakes:

  1. a crash part-way through the silver job, rerun with APPEND writes      -> double counting
  2. the same crash, rerun with OVERWRITE (idempotent) writes                -> correct
  3. the same data with schema-drift handling switched off                  -> the job stops
"""

from __future__ import annotations

import argparse
import json
import shutil
import tempfile
from pathlib import Path

import pandas as pd

from minibigdata import quality
from minibigdata.governance import lineage_graph
from minibigdata.pipeline import Lake, SchemaDriftError, SimulatedCrash, gold, ingest, parse_bronze, silver

ROOT = Path(__file__).resolve().parent.parent
RAW, REF = ROOT / "data" / "raw" / "taps", ROOT / "data" / "reference"


def load_reference() -> dict[str, pd.DataFrame]:
    return {name: pd.read_csv(REF / f"{name}.csv") for name in ("routes", "stops", "fares", "customers")}


def main_run(lake_dir: Path) -> dict:
    ref = load_reference()
    stops = set(ref["stops"]["stop_id"])
    if lake_dir.exists():
        shutil.rmtree(lake_dir)
    lake = Lake(lake_dir)

    ing = ingest(RAW, lake)
    parsed, dead, _ = parse_bronze(lake)
    checks = quality.tap_checks(parsed, ref["stops"], ref["fares"])
    sil = silver(lake, stops)
    revenue = gold(lake)

    quarantine = lake.read("quarantine/taps")
    return {
        "ingest": {"records": ing["records"], "partition_sizes": ing["partition_sizes"], "lag_after": ing["lag"],
                   "assignment": ing["assignment"], "bronze_partitions": lake.partitions("bronze/taps")},
        "silver": sil.__dict__,
        "silver_partitions": lake.partitions("silver/taps"),
        "quarantine_reasons": quarantine["reason"].value_counts().to_dict() if len(quarantine) else {},
        "quality": quality.report(checks).to_dict("records"),
        "gold_revenue_cents": revenue,
        "lineage": lineage_graph(lake.lineage()),
        "late_partitions": _late_partitions(lake),
    }


def _late_partitions(lake: Lake) -> dict:
    """How many taps of each event date arrived on a later day (and so sit in a later bronze partition)?"""
    taps = lake.read("silver/taps")
    late = taps[taps["arrival_time"].str[:10] > taps["event_date"]]
    return late.groupby("event_date").size().to_dict()


def failure_drills(work: Path) -> dict:
    ref = load_reference()
    stops = set(ref["stops"]["stop_id"])
    out = {}

    # One clean ingest, copied into a fresh lake for each drill
    base = Lake(work / "base")
    ingest(RAW, base)

    for mode in ("append", "overwrite"):
        lake_dir = work / mode
        shutil.copytree(work / "base", lake_dir)
        lake = Lake(lake_dir)
        try:
            silver(lake, stops, mode=mode, crash_after=3)          # crash after writing 3 event-date partitions
        except SimulatedCrash:
            pass
        silver(lake, stops, mode=mode)                             # the retry
        out[mode] = gold(lake, mode="overwrite")
        if mode == "overwrite":                                    # and once more: nothing may change
            silver(lake, stops, mode=mode)
            out["rerun_identical"] = gold(lake, mode="overwrite") == out[mode]

    lake = Lake(work / "base")
    try:
        silver(lake, stops, handle_drift=False)
        out["strict_schema"] = "completed"
    except SchemaDriftError as e:
        out["strict_schema"] = f"stopped: {e}"
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--lake", default=str(ROOT / "lake"))
    args = parser.parse_args()
    if not RAW.exists():
        raise SystemExit("No raw data yet: run `python generate_data.py` first.")

    results = main_run(Path(args.lake))
    with tempfile.TemporaryDirectory() as tmp:
        results["drills"] = failure_drills(Path(tmp))

    if args.json:
        print(json.dumps(results, indent=2, default=str))
        return

    i, s = results["ingest"], results["silver"]
    print("HARBOUR CITY TRANSIT: one week of taps\n")
    print(f"INGEST   {i['records']:,} lines -> log with 6 partitions {i['partition_sizes']} -> bronze "
          f"({len(i['bronze_partitions'])} arrival-date partitions, consumer lag {sum(i['lag_after'])})")
    print(f"SILVER   parsed {s['parsed']:,} | dead-letter {s['dlq']} | quarantined {s['quarantined']:,} | "
          f"duplicates removed {s['duplicates_removed']:,} | schema-mapped {s['drift_records']:,} | written {s['written']:,}")
    print("         quarantine reasons: " + ", ".join(f"{k} {v:,}" for k, v in results["quarantine_reasons"].items()))
    print("         taps that arrived on a later day than they happened: "
          + ", ".join(f"{k} {v}" for k, v in results["late_partitions"].items()))
    print("GOLD     revenue by event date: " + ", ".join(f"{d[5:]} ${c / 100:,.0f}" for d, c in results["gold_revenue_cents"].items()))
    print("\nQUALITY (parsed records, before cleaning)")
    for c in results["quality"]:
        print(f"  {c['dimension']:<13} {c['check']:<40} {c['failed']:>6,} of {c['total']:,} ({c['failed_pct']:.2f}%)")
    print("\nLINEAGE")
    for table, node in results["lineage"].items():
        print(f"  {table:<28} <- {', '.join(node['inputs']):<28} {node['rows']:>9,} rows in {node['writes']} writes")
    d = results["drills"]
    total = lambda r: sum(r.values()) / 100
    print("\nFAILURE DRILLS (crash after 3 silver partitions, then retry)")
    print(f"  append writes:    weekly revenue ${total(d['append']):,.2f}")
    print(f"  overwrite writes: weekly revenue ${total(d['overwrite']):,.2f}  (correct: ${total(results['gold_revenue_cents']):,.2f})")
    print(f"  overwrite, run a third time: unchanged = {d['rerun_identical']}")
    print(f"  strict schema:    {d['strict_schema']}")


if __name__ == "__main__":
    main()
