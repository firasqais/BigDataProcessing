import json
from datetime import date

import numpy as np
import pandas as pd
import pytest

from minibigdata import governance, quality
from minibigdata.pipeline import Lake, SchemaDriftError, SimulatedCrash, gold, ingest, silver

STOPS = {"S01-01", "S01-05"}


def _write_raw(raw):
    lines = {
        "2026-03-02": [
            {"tap_id": "T1", "card_id": "C1", "event_time": "2026-03-02T08:00:00", "arrival_time": "2026-03-02T08:00:01",
             "route_id": "R01", "stop_id": "S01-01", "tap_type": "on", "device_id": "B1", "fare_cents": 0},
            {"tap_id": "T2", "card_id": "C1", "event_time": "2026-03-02T08:10:00", "arrival_time": "2026-03-02T08:10:01",
             "route_id": "R01", "stop_id": "S01-05", "tap_type": "off", "device_id": "B1", "fare_cents": 330},
            {"tap_id": "T2", "card_id": "C1", "event_time": "2026-03-02T08:10:00", "arrival_time": "2026-03-02T08:10:30",
             "route_id": "R01", "stop_id": "S01-05", "tap_type": "off", "device_id": "B1", "fare_cents": 330},   # retry
            {"tap_id": "T3", "card_id": None, "event_time": "2026-03-02T09:00:00", "arrival_time": "2026-03-02T09:00:01",
             "route_id": "R01", "stop_id": "S01-01", "tap_type": "on", "device_id": "B1", "fare_cents": 0},     # invalid
        ],
        "2026-03-03": [
            {"tap_id": "T4", "card_id": "C2", "event_time": "2026-03-03T08:00:00", "arrival_time": "2026-03-03T08:00:01",
             "route_id": "R01", "stop_id": "S01-05", "tap_type": "off", "device_id": "B2", "fare": "2.20",
             "payment_type": "phone"},                                                                          # new schema
        ],
    }
    for day, recs in lines.items():
        folder = raw / f"arrival_date={day}"
        folder.mkdir(parents=True)
        text = "\n".join(json.dumps(r) for r in recs)
        if day == "2026-03-03":
            text += '\n{"tap_id":"T5","card_'                                                                  # malformed
        (folder / "part-000.jsonl").write_text(text + "\n")


@pytest.fixture
def lake(tmp_path):
    _write_raw(tmp_path / "raw")
    lk = Lake(tmp_path / "lake")
    ingest(tmp_path / "raw", lk, partitions=2, consumers=2)
    return lk


def test_silver_handles_duplicates_invalid_malformed_and_drift(lake):
    r = silver(lake, STOPS)
    assert (r.parsed, r.dlq, r.quarantined, r.duplicates_removed, r.written, r.drift_records) == (5, 1, 1, 1, 3, 1)
    taps = lake.read("silver/taps")
    assert taps.loc[taps["tap_id"] == "T4", "fare_cents"].item() == "220"
    assert gold(lake) == {"2026-03-02": 330, "2026-03-03": 220}


def test_overwrite_is_idempotent_and_append_is_not(lake, tmp_path):
    silver(lake, STOPS)
    first = gold(lake)
    silver(lake, STOPS)
    assert gold(lake) == first
    silver(lake, STOPS, mode="append")
    assert gold(lake) == {k: 2 * v for k, v in first.items()}


def test_crash_then_retry(lake):
    with pytest.raises(SimulatedCrash):
        silver(lake, STOPS, crash_after=1)
    silver(lake, STOPS)
    assert gold(lake) == {"2026-03-02": 330, "2026-03-03": 220}


def test_strict_schema_stops_on_drift(lake):
    with pytest.raises(SchemaDriftError):
        silver(lake, STOPS, handle_drift=False)


def test_lineage_is_recorded(lake):
    silver(lake, STOPS)
    gold(lake)
    graph = governance.lineage_graph(lake.lineage())
    assert graph["silver/taps"]["inputs"] == ["bronze/taps"]
    assert graph["gold/daily_revenue"]["inputs"] == ["silver/taps"]


def test_quality_on_the_tutorial_sensor_data():
    """The classic sensor-readings exercise: 10 rows with planted problems."""
    df = pd.DataFrame({
        "reading_id": [1, 2, 3, 4, 5, 5, 7, 8, 9, 10],
        "sensor_id": ["S1", "S2", "S1", None, "S3", "S3", "S2", "S1", "S3", "S2"],
        "temperature_c": [21.5, 22.0, np.nan, 23.1, 150.0, 150.0, 21.8, -80.0, 22.4, np.nan],
    })
    assert quality.completeness(df, "sensor_id").pct == 10
    assert quality.completeness(df, "temperature_c").pct == 20
    assert quality.uniqueness(df, "reading_id").failed == 1
    in_range = df["temperature_c"].between(-40, 60) | df["temperature_c"].isna()
    assert quality.validity(df, "-40 to 60 C", in_range).failed == 3


def test_masking_tokenising_and_policy():
    assert governance.mask_card("C01234") == "C***34"
    key = b"secret"
    assert governance.tokenise("C01234", key) == governance.tokenise("C01234", key) != governance.tokenise("C01235", key)
    df = pd.DataFrame({"card_id": ["C1"], "email": ["a@b.com"], "postcode": [2042], "event_time": ["2026-03-02T08:17:00"]})
    view = governance.apply_policy(df, "analyst", key, "salt")
    assert "email" not in view and view["postcode"].item() == "20xx" and view["event_time"].item() == "2026-03-02 08:00"
    assert "card_id" not in governance.apply_policy(df, "public_dashboard", key, "salt")


def test_retention(tmp_path):
    for d in ("2025-01-01", "2026-02-01", "2026-03-01"):
        (tmp_path / f"event_date={d}").mkdir()
    expired = governance.enforce_retention(tmp_path, "event_date", keep_days=365, today=date(2026, 3, 2), dry_run=False)
    assert expired == ["event_date=2025-01-01"]
    assert len(list(tmp_path.iterdir())) == 2
