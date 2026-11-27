# Python

Everything on the pages is computed here, in plain Python with numpy and pandas. No cluster, no Java: the point is to see each mechanism
work in code short enough to read. Spark and Kafka equivalents are in [`docs/cheat-sheet.md`](../docs/cheat-sheet.md).

```bash
pip install -r requirements.txt
python generate_data.py         # one seeded week of taps → ../data/
python run_pipeline.py          # ingest → bronze → silver → gold, quality, lineage, failure drills (~20 s)
python experiments.py           # MapReduce, engines, partitioning and file-format measurements
python build_web_data.py        # regenerates ../assets/pipeline-data.js for the pages
pytest                          # 22 tests; generates the data first if it's missing
```

## `minibigdata`

| Module | What it shows | Used on |
|---|---|---|
| `mapreduce.py` | `run(splits, mapper, reducer, combiner, num_reducers, partitioner)`: map, combine, hash-partition, shuffle, sort, reduce, with shuffle statistics and skew | 02 |
| `jobs.py` | Word count, revenue per route, the right and wrong way to average, an inverted index, a reduce-side join, key salting | 02 |
| `iterative.py` | The same k-means run MapReduce-style (re-read every iteration) and Spark-style (parse once, keep in memory) | 03 |
| `log.py` | A Kafka-like topic: key hashing to partitions, consumer groups with range assignment, offsets, commit, lag, replay | 04 |
| `colstore.py` | A Parquet-like columnar file: row groups, per-column compressed chunks, min/max statistics, column pruning, predicate pushdown | 05 |
| `pipeline.py` | A medallion lake: idempotent partition writes, dead-letter queue, quarantine, schema-drift handling, deduplication, late data, lineage | 06 |
| `quality.py` | The six data-quality dimensions as checks with failure counts and examples | 07 |
| `governance.py` | Masking, HMAC tokenising, salted hashing, generalising, role policies, retention, lineage graph | 09 |

`colstore` and `log` are teaching models. In real work, use pyarrow for Parquet and a Kafka client library.

## Output of `run_pipeline.py`

```text
HARBOUR CITY TRANSIT: one week of taps

INGEST   147,729 lines -> log with 6 partitions [24314, 25065, 24522, 25042, 24611, 24175] -> bronze (8 arrival-date partitions, consumer lag 0)
SILVER   parsed 147,702 | dead-letter 27 | quarantined 1,060 | duplicates removed 2,139 | schema-mapped 16,885 | written 144,503
         quarantine reasons: missing card_id 434, unknown stop_id 307, event_time after arrival_time 244, negative fare 75
...
FAILURE DRILLS (crash after 3 silver partitions, then retry)
  append writes:    weekly revenue $287,151.80
  overwrite writes: weekly revenue $192,480.90  (correct: $192,480.90)
  overwrite, run a third time: unchanged = True
  strict schema:    stopped: unexpected fields ['fare', 'payment_type'] in T0073878
```

The lake is written to `../lake/` (ignored by git): browse its folders to see bronze, silver, gold, the dead-letter queue, quarantine and `_lineage.jsonl`.
