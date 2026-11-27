"""Measure the six data-quality dimensions.

Each check returns how many rows failed out of how many, so quality becomes a number you can
track over time and alert on, not an opinion. Run the checks where data enters the lake:
problems caught at ingest are cheap; problems found in a board report are not.
"""

from __future__ import annotations

from dataclasses import dataclass

import pandas as pd


@dataclass
class Check:
    dimension: str
    name: str
    failed: int
    total: int
    example: str = ""

    @property
    def pct(self) -> float:
        return 100 * self.failed / self.total if self.total else 0.0

    @property
    def passed(self) -> bool:
        return self.failed == 0


def completeness(df: pd.DataFrame, column: str) -> Check:
    missing = df[column].isna()
    return Check("Completeness", f"{column} is present", int(missing.sum()), len(df),
                 _example(df[missing], "tap_id"))


def uniqueness(df: pd.DataFrame, key: str) -> Check:
    dup = df.duplicated(key, keep="first")
    return Check("Uniqueness", f"{key} is unique", int(dup.sum()), len(df), _example(df[dup], key))


def validity(df: pd.DataFrame, name: str, valid: pd.Series) -> Check:
    bad = ~valid.fillna(False)
    return Check("Validity", name, int(bad.sum()), len(df), _example(df[bad], "tap_id"))


def consistency(df: pd.DataFrame, name: str, consistent: pd.Series) -> Check:
    bad = ~consistent.fillna(False)
    return Check("Consistency", name, int(bad.sum()), len(df), _example(df[bad], "tap_id"))


def timeliness(df: pd.DataFrame, max_delay: str = "2min") -> Check:
    delay = pd.to_datetime(df["arrival_time"]) - pd.to_datetime(df["event_time"], errors="coerce")
    late = delay > pd.Timedelta(max_delay)
    return Check("Timeliness", f"arrives within {max_delay}", int(late.sum()), len(df), _example(df[late], "tap_id"))


def accuracy(df: pd.DataFrame, name: str, accurate: pd.Series) -> Check:
    bad = ~accurate.fillna(False)
    return Check("Accuracy", name, int(bad.sum()), len(df), _example(df[bad], "tap_id"))


def _example(df: pd.DataFrame, column: str) -> str:
    return str(df[column].iloc[0]) if len(df) and column in df else ""


def report(checks: list[Check]) -> pd.DataFrame:
    return pd.DataFrame([{"dimension": c.dimension, "check": c.name, "failed": c.failed, "total": c.total,
                          "failed_pct": round(c.pct, 3), "example": c.example} for c in checks])


def tap_checks(df: pd.DataFrame, stops: pd.DataFrame, fares: pd.DataFrame) -> list[Check]:
    """The checks for Harbour City Transit taps (df = parsed records, before cleaning)."""
    stop_ids = set(stops["stop_id"])
    fare_cents = pd.to_numeric(df["fare_cents"], errors="coerce")
    ev = pd.to_datetime(df["event_time"], errors="coerce")
    ar = pd.to_datetime(df["arrival_time"], errors="coerce")

    # Accuracy: an off-tap's fare should match the fare table for the distance travelled.
    # Pair each off-tap with the same card's previous on-tap on the same route.
    ordered = df.assign(_t=ev).sort_values(["card_id", "_t"])
    prev = ordered.groupby("card_id")[["tap_type", "stop_id", "route_id"]].shift(1)
    offs = ordered[(ordered["tap_type"] == "off") & (prev["tap_type"] == "on") & (prev["route_id"] == ordered["route_id"])]
    seq_off = offs["stop_id"].str[-2:].astype(int)
    seq_on = prev.loc[offs.index, "stop_id"].str[-2:].astype(int)
    zones = 1 + ((seq_off - seq_on).clip(lower=1) - 1) // 3
    expected = zones.map(dict(zip(fares["zones"].astype(int), fares["fare_cents"].astype(int))))
    fare_ok = pd.Series(True, index=df.index)
    fare_ok.loc[offs.index] = pd.to_numeric(offs["fare_cents"], errors="coerce") == expected

    # Consistency: a tap-off should be on the same route as the card's previous tap-on
    off_rows = ordered[(ordered["tap_type"] == "off") & (prev["tap_type"] == "on")]
    same_route = pd.Series(True, index=df.index)
    same_route.loc[off_rows.index] = off_rows["route_id"] == prev.loc[off_rows.index, "route_id"]

    return [
        completeness(df, "card_id"),
        uniqueness(df, "tap_id"),
        validity(df, "stop_id is a known stop", df["stop_id"].isin(stop_ids)),
        validity(df, "fare_cents >= 0", fare_cents.ge(0) | fare_cents.isna()),
        validity(df, "event_time is not after arrival", (ev <= ar + pd.Timedelta(minutes=5)) | ev.isna()),
        consistency(df, "tap-off on the same route as tap-on", same_route),
        timeliness(df, "2min"),
        accuracy(df, "fare matches the fare table", fare_ok),
    ]
