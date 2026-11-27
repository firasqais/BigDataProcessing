import pytest

from minibigdata import jobs, mapreduce


def test_word_count():
    result, stats = mapreduce.run([["big data big"], ["data tools"]], jobs.wc_map, jobs.wc_reduce, num_reducers=2)
    assert dict(result) == {"big": 2, "data": 2, "tools": 1}
    assert stats.map_output_records == 5 and stats.shuffled_records == 5


def test_combiner_gives_same_answer_with_less_shuffle():
    lines = ["spark kafka spark", "kafka hdfs", "spark hdfs hdfs"] * 50
    splits = mapreduce.split_evenly(lines, 3)
    plain, s1 = mapreduce.run(splits, jobs.wc_map, jobs.wc_reduce)
    comb, s2 = mapreduce.run(splits, jobs.wc_map, jobs.wc_reduce, combiner=jobs.wc_combine)
    assert dict(plain) == dict(comb) == {"spark": 150, "kafka": 100, "hdfs": 150}
    assert s2.shuffled_records == 9 < s1.shuffled_records == 400


def test_average_needs_sum_and_count_not_an_average_combiner():
    taps = [{"tap_type": "off", "route_id": "R1", "fare_cents": f} for f in (100, 100, 100, 400)]
    splits = [taps[:3], taps[3:]]                                    # uneven splits
    right, _ = mapreduce.run(splits, jobs.revenue_map, jobs.revenue_reduce, combiner=jobs.revenue_combine)
    wrong, _ = mapreduce.run(splits, jobs.avg_map, jobs.avg_reduce, combiner=jobs.wrong_avg_combine)
    assert dict(right)["R1"]["avg_fare_cents"] == 175.0
    assert dict(wrong)["R1"] == 250.0                              # (100 + 400) / 2: an average of averages


def test_parallel_map_matches_serial():
    lines = [f"word{i % 7} word{i % 3}" for i in range(1000)]
    splits = mapreduce.split_evenly(lines, 4)
    serial, _ = mapreduce.run(splits, jobs.wc_map, jobs.wc_reduce)
    parallel, _ = mapreduce.run(splits, jobs.wc_map, jobs.wc_reduce, workers=2)
    assert dict(serial) == dict(parallel)


def test_reduce_side_join_and_inverted_index():
    stops = [{"stop_id": "S1", "route_id": "R1", "postcode": 2000}, {"stop_id": "S2", "route_id": "R2", "postcode": 2000}]
    taps = [{"tap_id": "T1", "stop_id": "S1"}, {"tap_id": "T2", "stop_id": "S2"}, {"tap_id": "T3", "stop_id": "S9"}]
    joined, _ = mapreduce.run([[("stop", s) for s in stops], [("tap", t) for t in taps]], jobs.join_map, jobs.join_reduce)
    assert {k: v["postcode"] for k, v in joined} == {"T1": 2000, "T2": 2000, "T3": None}
    index, _ = mapreduce.run([stops], jobs.index_map, jobs.index_reduce)
    assert dict(index) == {2000: ["R1", "R2"]}


def test_salting_spreads_a_low_cardinality_key():
    import random
    random.seed(1)
    keys = ["on"] * 3000 + ["off"] * 3000
    splits = mapreduce.split_evenly(keys, 4)
    plain, s1 = mapreduce.run(splits, jobs.count_map, jobs.wc_reduce, num_reducers=6)
    salted, s2 = mapreduce.run(splits, jobs.salted_map, jobs.wc_reduce, num_reducers=6)
    final, _ = mapreduce.run([salted], jobs.unsalt_map, jobs.wc_reduce)
    assert dict(final) == dict(plain) == {"on": 3000, "off": 3000}
    assert s1.shuffle_records_per_reducer.count(0) >= 4             # most reducers idle
    assert s2.skew < s1.skew
