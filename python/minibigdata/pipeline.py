"""A bronze -> silver -> gold data lake, built to survive failure.

    lake = Lake("lake/")
    ingest(raw_dir, lake)                 # ELT: land every raw line, untouched, in bronze
    silver(lake, reference)               # parse, fix the schema, validate, de-duplicate
    gold(lake, reference)                 # business tables: revenue, trips, busiest hours

The ideas it demonstrates:

* ELT and the medallion layers: raw data is kept (bronze), so any bug downstream can be fixed
  and replayed. Silver is cleaned and conformed; gold is ready for reports.
* Idempotent writes: write_partition(mode="overwrite") replaces a whole partition, so rerunning a
  job gives the same result. mode="append" adds files, so a rerun after a crash double-counts.
* A dead-letter queue (DLQ) for lines that can't be parsed, and a quarantine for records that
  break a rule, so one bad record never stops the job.
* Schema drift: new fields and renamed fields are mapped to the canonical schema, or the job
  fails loudly if drift handling is switched off.
* Lineage: every write is logged with its inputs and row counts, so any number can be traced back.
"""

from __future__ import annotations

import json
import shutil
import uuid
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import pandas as pd

from .log import ConsumerGroup, Topic

CANONICAL = ["tap_id", "card_id", "event_time", "arrival_time", "route_id", "stop_id",
             "tap_type", "device_id", "fare_cents", "payment_type"]


class SchemaDriftError(Exception):
    """Raised when a record doesn't match the expected schema and drift handling is off."""


class SimulatedCrash(Exception):
    """Raised on purpose to show what a rerun does after a failure part-way through a job."""


# ---------------------------------------------------------------- the lake
class Lake:
    """A folder of tables, each split into Hive-style partitions: table/key=value/part-NNN.csv"""

    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.run_id = uuid.uuid4().hex[:8]

    def partition_dir(self, table: str, key: str, value: str) -> Path:
        return self.root / table / f"{key}={value}"

    def write_partition(self, table: str, key: str, value: str, df: pd.DataFrame, mode: str = "overwrite",
                        inputs: list[str] | None = None, step: str = "") -> Path:
        folder = self.partition_dir(table, key, value)
        if mode == "overwrite" and folder.exists():
            shutil.rmtree(folder)                  # replace the partition: running twice == running once
        folder.mkdir(parents=True, exist_ok=True)
        n = len(list(folder.glob("part-*.csv")))
        path = folder / f"part-{n:03d}.csv"        # append: a new file next to the old ones
        df.to_csv(path, index=False)
        self.log_lineage(step, inputs or [], f"{table}/{key}={value}", len(df), mode)
        return path

    def read(self, table: str) -> pd.DataFrame:
        files = sorted((self.root / table).glob("*=*/part-*.csv"))
        if not files:
            return pd.DataFrame()
        frames = []
        for f in files:
            part = pd.read_csv(f, dtype=str, keep_default_na=False, na_values=[""])
            key, value = f.parent.name.split("=", 1)
            part[key] = value
            frames.append(part)
        return pd.concat(frames, ignore_index=True)

    def partitions(self, table: str) -> list[str]:
        return sorted(p.name.split("=", 1)[1] for p in (self.root / table).glob("*=*") if p.is_dir())

    def log_lineage(self, step: str, inputs: list[str], output: str, rows: int, mode: str) -> None:
        entry = {"run": self.run_id, "time": datetime.now().isoformat(timespec="seconds"), "step": step,
                 "inputs": inputs, "output": output, "rows": rows, "mode": mode}
        with open(self.root / "_lineage.jsonl", "a") as fh:
            fh.write(json.dumps(entry) + "\n")

    def lineage(self) -> list[dict]:
        path = self.root / "_lineage.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


# ---------------------------------------------------------------- ingest (bronze)
def ingest(raw_dir: str | Path, lake: Lake, partitions: int = 6, consumers: int = 3) -> dict:
    """Read raw files, publish every line to a log keyed by card, and land it untouched in bronze.

    Bronze is partitioned by ARRIVAL date: that's all ingestion knows. Nothing is parsed or dropped.
    """
    topic = Topic("taps", partitions=partitions)
    for f in sorted(Path(raw_dir).glob("arrival_date=*/*.jsonl")):
        day = f.parent.name.split("=", 1)[1]          # the landing folder tells us the arrival date
        for line in f.read_text().splitlines():
            key = None
            try:
                key = json.loads(line).get("card_id")
            except json.JSONDecodeError:
                pass                                  # unparseable lines still get stored: no data is lost
            topic.produce(key, (day, line))

    group = ConsumerGroup(topic, "bronze-writer", [f"worker-{i}" for i in range(consumers)])
    by_day: dict[str, list[str]] = {}
    for member in group.members:
        while batch := group.poll(member, max_records=5_000):
            for r in batch:
                day, line = r.value
                by_day.setdefault(day, []).append(line)
            group.commit(member)
    for day, lines in sorted(by_day.items()):
        lake.write_partition("bronze/taps", "arrival_date", day, pd.DataFrame({"raw": lines}),
                             inputs=["raw/taps"], step="ingest")
    return {"records": len(topic), "partition_sizes": topic.end_offsets(), "lag": group.lag(),
            "assignment": group.assignment}


# ---------------------------------------------------------------- silver
@dataclass
class SilverResult:
    parsed: int
    dlq: int
    quarantined: int
    duplicates_removed: int
    written: int
    drift_records: int


def parse_bronze(lake: Lake, handle_drift: bool = True) -> tuple[pd.DataFrame, pd.DataFrame, int]:
    """Parse every bronze line. Returns (records, dead_letters, records that needed schema mapping)."""
    bronze = lake.read("bronze/taps")
    rows, dead, drift = [], [], 0
    for line, day in zip(bronze["raw"], bronze["arrival_date"]):
        try:
            rec = json.loads(line)
        except json.JSONDecodeError as e:
            dead.append({"arrival_date": day, "raw": line, "error": f"malformed JSON: {e.msg}"})
            continue
        unknown = set(rec) - set(CANONICAL) - {"fare"}
        if "fare" in rec or "payment_type" in rec or unknown:
            if not handle_drift:
                raise SchemaDriftError(f"unexpected fields {sorted(set(rec) - set(CANONICAL[:-1]))} in {rec['tap_id']}")
            drift += 1
            if "fare" in rec:                       # renamed and retyped: "3.30" dollars -> 330 cents
                rec["fare_cents"] = round(float(rec.pop("fare")) * 100)
        rows.append({c: rec.get(c) for c in CANONICAL})
    return pd.DataFrame(rows, columns=CANONICAL), pd.DataFrame(dead, columns=["arrival_date", "raw", "error"]), drift


def validate(df: pd.DataFrame, stops: set[str]) -> pd.Series:
    """One reason per row ('' if valid). The first broken rule wins."""
    ev = pd.to_datetime(df["event_time"], errors="coerce")
    ar = pd.to_datetime(df["arrival_time"], errors="coerce")
    fare = pd.to_numeric(df["fare_cents"], errors="coerce")
    rules = [
        ("missing card_id", df["card_id"].isna()),
        ("unknown stop_id", ~df["stop_id"].isin(stops)),
        ("bad tap_type", ~df["tap_type"].isin(["on", "off"])),
        ("negative fare", fare < 0),
        ("event_time after arrival_time", ev > ar + pd.Timedelta(minutes=5)),
        ("unparseable time", ev.isna() | ar.isna()),
    ]
    reason = pd.Series("", index=df.index)
    for name, broken in reversed(rules):
        reason = reason.mask(broken.fillna(False), name)
    return reason


def silver(lake: Lake, stops: set[str], mode: str = "overwrite", handle_drift: bool = True,
           crash_after: int | None = None) -> SilverResult:
    """Bronze -> silver: parse, map schema drift, validate, de-duplicate, partition by EVENT date."""
    df, dead, drift = parse_bronze(lake, handle_drift)
    if len(dead):
        lake.write_partition("dlq/taps", "run", lake.run_id, dead, inputs=["bronze/taps"], step="silver")

    reason = validate(df, stops)
    bad = df[reason != ""].assign(reason=reason[reason != ""])
    if len(bad):
        lake.write_partition("quarantine/taps", "run", lake.run_id, bad, inputs=["bronze/taps"], step="silver")
    good = df[reason == ""].copy()

    # De-duplicate: a retried tap has the same tap_id; keep the first one to arrive
    good = good.sort_values("arrival_time")
    before = len(good)
    good = good.drop_duplicates("tap_id", keep="first")
    removed = before - len(good)

    good["event_date"] = good["event_time"].str[:10]
    written = 0
    for i, (day, part) in enumerate(sorted(good.groupby("event_date"))):
        if crash_after is not None and i == crash_after:
            raise SimulatedCrash(f"crashed after writing {i} silver partitions")
        lake.write_partition("silver/taps", "event_date", day, part.drop(columns="event_date").sort_values("event_time"),
                             mode=mode, inputs=["bronze/taps"], step="silver")
        written += len(part)
    return SilverResult(len(df), len(dead), len(bad), removed, written, drift)


# ---------------------------------------------------------------- gold
def gold(lake: Lake, mode: str = "overwrite") -> dict:
    """Silver -> gold: daily revenue per route and taps per hour, partitioned by event date."""
    taps = lake.read("silver/taps")
    taps["fare_cents"] = pd.to_numeric(taps["fare_cents"])
    taps["hour"] = taps["event_time"].str[11:13].astype(int)
    out = {}
    for day, part in taps.groupby("event_date"):
        offs = part[part["tap_type"] == "off"]
        revenue = (offs.groupby("route_id").agg(trips=("tap_id", "size"), revenue_cents=("fare_cents", "sum"))
                   .reset_index())
        lake.write_partition("gold/daily_revenue", "event_date", day, revenue, mode=mode,
                             inputs=[f"silver/taps/event_date={day}"], step="gold")
        hourly = (part[part["tap_type"] == "on"].groupby(["route_id", "hour"]).size().rename("boardings").reset_index())
        lake.write_partition("gold/hourly_boardings", "event_date", day, hourly, mode=mode,
                             inputs=[f"silver/taps/event_date={day}"], step="gold")
        out[day] = int(revenue["revenue_cents"].sum())
    return out
