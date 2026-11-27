"""The full week of Harbour City Transit data, generated and run end to end."""

import subprocess
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent.parent


@pytest.fixture(scope="module")
def results(tmp_path_factory):
    if not (HERE.parent / "data" / "raw" / "taps").exists():
        subprocess.run([sys.executable, str(HERE / "generate_data.py")], check=True)
    import run_pipeline
    out = run_pipeline.main_run(tmp_path_factory.mktemp("lake"))
    out["drills"] = run_pipeline.failure_drills(tmp_path_factory.mktemp("drills"))
    return out


def test_ingest(results):
    assert results["ingest"]["records"] == 147_729
    assert sum(results["ingest"]["lag_after"]) == 0


def test_silver(results):
    s = results["silver"]
    assert (s["dlq"], s["quarantined"], s["duplicates_removed"], s["written"]) == (27, 1_060, 2_139, 144_503)
    assert results["late_partitions"]["2026-03-04"] == 209          # the bus that was offline on Wednesday afternoon


def test_gold_and_drills(results):
    correct = sum(results["gold_revenue_cents"].values())
    assert correct == 19_248_090
    assert sum(results["drills"]["overwrite"].values()) == correct
    assert sum(results["drills"]["append"].values()) > correct
    assert results["drills"]["rerun_identical"] is True
    assert results["drills"]["strict_schema"].startswith("stopped")
