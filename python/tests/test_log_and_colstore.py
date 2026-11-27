import numpy as np
import pandas as pd

from minibigdata import colstore
from minibigdata.log import ConsumerGroup, Topic


def test_same_key_same_partition_in_order():
    t = Topic("t", partitions=4)
    recs = [t.produce("card-1", i) for i in range(10)]
    assert len({r.partition for r in recs}) == 1
    assert [r.offset for r in recs] == list(range(10))


def test_consumer_group_assignment_and_idle_members():
    t = Topic("t", partitions=6)
    g = ConsumerGroup(t, "g", [f"c{i}" for i in range(8)])
    owned = [p for ps in g.assignment.values() for p in ps]
    assert sorted(owned) == list(range(6))                         # every partition has exactly one owner
    assert sum(1 for ps in g.assignment.values() if not ps) == 2    # 8 members, 6 partitions: 2 idle


def test_commit_lag_and_replay():
    t = Topic("t", partitions=2)
    for i in range(100):
        t.produce(f"k{i}", i)
    g = ConsumerGroup(t, "g", ["a"])
    first = g.poll("a", max_records=1000)
    assert len(first) == 100 and sum(g.lag()) == 100               # read but not committed
    g.commit("a")
    assert sum(g.lag()) == 0 and g.poll("a") == []
    g.seek_to_beginning()
    assert len(g.poll("a", max_records=1000)) == 100                # history replayed


def _df(n=25_000):
    rng = np.random.default_rng(0)
    return pd.DataFrame({"day": np.repeat([f"2026-03-0{d}" for d in range(1, 6)], n // 5),
                         "route": rng.choice(["R1", "R2", "R3"], n), "fare": rng.integers(200, 500, n)})


def test_colstore_round_trip(tmp_path):
    df = _df()
    colstore.write_table(df, tmp_path / "t.col", row_group_size=5_000)
    back, stats = colstore.read_table(tmp_path / "t.col")
    pd.testing.assert_frame_equal(back, df, check_dtype=False)
    assert stats.bytes_read < stats.file_bytes


def test_column_pruning_and_predicate_pushdown(tmp_path):
    df = _df()
    colstore.write_table(df, tmp_path / "t.col", row_group_size=5_000)
    footer = colstore.read_footer(tmp_path / "t.col")
    one_col, s1 = colstore.read_table(tmp_path / "t.col", columns=["day"])
    assert s1.bytes_read == sum(rg["columns"]["day"]["length"] for rg in footer["row_groups"])
    assert s1.fraction_read < 0.1                                    # one well-compressed column of three
    day, s2 = colstore.read_table(tmp_path / "t.col", columns=["fare"], filters=[("day", "==", "2026-03-03")])
    assert s2.row_groups_skipped == 4 and s2.row_groups_read == 1
    assert day["fare"].sum() == df.loc[df["day"] == "2026-03-03", "fare"].sum()
