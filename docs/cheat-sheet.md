# Cheat sheet

Every idea in this project, with the Python in this repository and the Spark or Kafka you'd use at scale.
The Spark and Kafka snippets are standard usage written for reference; they aren't run by this repository's tests.

## Choose the paradigm

| Need the answer… | Paradigm | Typical tools |
|---|---|---|
| Hours or days later, over a complete set | Batch | Spark, SQL engines, (Hadoop MapReduce) |
| Within seconds to a minute | Micro-batch | Spark Structured Streaming |
| Within milliseconds, per event | Stream | Flink, Kafka Streams |

Rule of thumb: the slowest paradigm that still meets the requirement.

## Delivery guarantees

| Guarantee | Meaning | How |
|---|---|---|
| At-most-once | May lose, never duplicates | Commit the offset before processing |
| At-least-once | Never loses, may duplicate | Commit after processing; retry on failure |
| Exactly-once *effect* | Each event counted once | At-least-once + idempotent writes or deduplication by ID |

## MapReduce

| Step | This repo | Spark |
|---|---|---|
| Word count | `mapreduce.run(splits, jobs.wc_map, jobs.wc_reduce)` | `rdd.flatMap(str.split).map(lambda w: (w, 1)).reduceByKey(add)` |
| Group and sum | `jobs.revenue_map`, `jobs.revenue_reduce` | `df.groupBy("route_id").agg(F.sum("fare_cents"))` |
| Combiner | `combiner=jobs.revenue_combine` | Automatic for `reduceByKey` and DataFrame aggregations |
| Average | Combine `(sum, count)`, divide at the end | `F.avg` does this for you |
| Salting a hot key | `jobs.salted_map`, then `jobs.unsalt_map` | `.withColumn("salt", (F.rand() * 32).cast("int")).groupBy("key", "salt").count().groupBy("key").sum("count")` |

The average-of-averages trap: a combiner that emits averages gives the wrong answer. Emit sums and counts.

## Engines

```python
points = spark.read.parquet("points").cache()   # parse once, keep in memory
for i in range(10):
    ...                                           # each iteration reads from memory
```

Spark also handles skew in joins automatically with adaptive query execution (`spark.sql.adaptive.skewJoin.enabled`, on by default in Spark 3.2+).

## Kafka

| Task | Command or setting |
|---|---|
| Create a topic | `kafka-topics.sh --bootstrap-server localhost:9092 --create --topic taps --partitions 6 --replication-factor 3` |
| See lag per partition | `kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group silver` |
| Replay from the start | `kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group silver --topic taps --reset-offsets --to-earliest --execute` (group stopped) |
| Read in Spark | `spark.readStream.format("kafka").option("kafka.bootstrap.servers", "…").option("subscribe", "taps").load()` |

- Order is guaranteed only within a partition. Key by the entity whose events must stay in order (`card_id`).
- A consumer group can't use more members than there are partitions.
- Lag growing at peak: add consumers (up to the partition count), make processing cheaper, or add partitions.

## File formats

```python
# pandas + pyarrow
df.to_parquet("silver/taps", partition_cols=["event_date"])
pd.read_parquet("silver/taps", columns=["fare_cents"], filters=[("event_date", "=", "2026-03-06")])

# Spark
df.write.mode("overwrite").partitionBy("event_date").parquet("silver/taps")
```

Column pruning needs a columnar format. Predicate pushdown works best when the data is sorted or partitioned by the filter column.

## Reliable pipelines

| Problem | Fix | Spark |
|---|---|---|
| Retries double the numbers | Overwrite one partition at a time | `spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")` then `.mode("overwrite").partitionBy("event_date")` |
| One bad line stops the job | Dead-letter queue | `spark.read.option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record").json(path)` (add the column to an explicit schema) |
| Invalid rows | Quarantine with a reason | `df.withColumn("reason", F.when(...))`, write rows with a reason elsewhere |
| Duplicates | Deduplicate by ID | `df.dropDuplicates(["tap_id"])`; in a stream, `.withWatermark("event_time", "10 minutes").dropDuplicates(["tap_id", "event_time"])` |
| Late data | Partition by event time; rebuild touched partitions | `partitionBy("event_date")` + backfill |
| Schema drift | Explicit schema; fail on unknown fields; map known changes | Read with `schema=`; a schema registry for Kafka |

Without `partitionOverwriteMode=dynamic`, Spark's overwrite replaces the **whole table**, not just the partitions in the DataFrame.

## Data quality

| Dimension | Question | pandas |
|---|---|---|
| Completeness | Is it there? | `df[col].notna().mean()` |
| Uniqueness | Is it there twice? | `df.duplicated(subset=key).sum()` |
| Validity | Does it follow the rules? | `(~df[col].between(lo, hi)).sum()` (NaN counts as outside) |
| Consistency | Do related values agree? | Compare columns or tables |
| Timeliness | Did it arrive in time? | `(df.arrival_time - df.event_time) > limit` |
| Accuracy | Does it match reality? | Compare with a trusted reference |

## Architectures

| | Lambda | Kappa | Lakehouse |
|---|---|---|---|
| Paths | Batch + speed | Stream only | One storage layer for both |
| Fix a mistake | Next batch run | Replay the log into version 2 | Rebuild partitions from bronze |
| Cost | Logic written twice | Long log retention | A table format, discipline about layers |

## Governance

| Control | Joinable? | Reversible? | This repo |
|---|---|---|---|
| Mask | No | No | `mask_card("C01234")` → `C***34` |
| Tokenise (HMAC) | Yes | Only with the key | `tokenise(v, key)` |
| Salted hash | Yes, same salt | No (but guessable for small sets) | `hash_email(v, salt)` |
| Generalise | Partly | No | `generalise_postcode(2042)` → `20xx` |
| Drop | No | No | `POLICY[role]` |

APP 3 collect only what's needed · APP 6 use only for the purpose · APP 8 care before sending overseas · APP 11 secure it, destroy or de-identify when no longer needed.
