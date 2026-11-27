# Exercises

Pen-and-paper practice first, then a lab, coding challenges on the transport week, and a design capstone. Answers are folded away:
try first, then check.

1. [Choose the paradigm](#1-choose-the-paradigm)
2. [Trace a MapReduce job](#2-trace-a-mapreduce-job)
3. [Diagnose the pipeline](#3-diagnose-the-pipeline)
4. [Governance quick fire](#4-governance-quick-fire)
5. [Lab: measure and clean ten sensor readings](#5-lab-measure-and-clean-ten-sensor-readings)
6. [Kafka partitions and consumers](#6-kafka-partitions-and-consumers)
7. [Coding challenges](#7-coding-challenges)
8. [Capstone: design the transport authority's platform](#8-capstone-design-the-transport-authoritys-platform)

---

## 1. Choose the paradigm

Choose **batch**, **micro-batch** or **stream** for each, and say how you'd get the right count if events can be retried.

1. Approve or decline a card payment.
2. Monthly electricity bills.
3. A marketing dashboard refreshing every 5 seconds.
4. Count taps per 5-minute window for platform crowding.

Extension: tap events can arrive up to 3 minutes late. What do you do, and what does it cost?

<details>
<summary>Answers</summary>

1. **Stream.** An answer after approval is worthless. Retries are certain, so get an exactly-once *effect*: at-least-once delivery plus idempotent processing keyed by the payment ID.
2. **Batch.** A bounded job over a complete month. A rerun must **overwrite** the month, not append to it.
3. **Micro-batch.** Seconds are fine and a lost or repeated event barely changes a dashboard: at-least-once is acceptable.
4. **Stream** with event-time tumbling windows and a watermark, deduplicating by tap ID.

Extension: set the watermark's allowed lateness to at least 3 minutes. Counts stay correct, but each window's result appears 3 minutes later:
completeness against latency. See [example 01](../examples/01-processing-paradigms/) and, for watermarks in depth, the companion project **Mining Data Streams**.

</details>

---

## 2. Trace a MapReduce job

Input lines: `spark kafka spark` · `kafka hdfs` · `spark hdfs hdfs`

1. Write the map output, the shuffle result and the reduce output.
2. With a combiner on each line, how many pairs cross the network?
3. Which word could cause skew, and what would you do if one word had a billion occurrences?

<details>
<summary>Answers</summary>

1. Map: (spark,1) (kafka,1) (spark,1) · (kafka,1) (hdfs,1) · (spark,1) (hdfs,1) (hdfs,1).
   Shuffle: spark → [1,1,1], kafka → [1,1], hdfs → [1,1,1]. Reduce: (spark,3) (kafka,2) (hdfs,3).
2. Without a combiner, 8 pairs. With one per line: (spark,2) (kafka,1) · (kafka,1) (hdfs,1) · (spark,1) (hdfs,2) = **6 pairs**.
   On real data the saving is far bigger: 72,231 → 96 in [example 02](../examples/02-mapreduce/).
3. Spark and hdfs tie at 3, so there's no real skew here. A billion-record key: use a combiner, salt the key (`word#0` … `word#31`, then add up),
   or write a custom partitioner. The shuffle groups by key across **all** lines, not within one line.

Check: type the lines into the trace on [example 02](../examples/02-mapreduce/).

</details>

---

## 3. Diagnose the pipeline

Name the likely cause and one fix.

1. Daily revenue is exactly double on days after an outage.
2. The job crashes every month when a partner adds a column.
3. Kafka consumer lag keeps growing at peak hour.
4. One malformed JSON line stops the nightly job.

<details>
<summary>Answers</summary>

1. A **non-idempotent retry** appended the same data again. Overwrite by partition (or deduplicate by ID). [Example 06](../examples/06-reliable-pipelines/), crash drill.
2. **Schema drift.** Read with an explicit schema, validate at ingest, use a schema registry, and map known changes deliberately.
3. **Back-pressure**: consumers can't keep up. Add consumers (up to the partition count), make processing cheaper, or add partitions. [Example 04](../examples/04-ingestion/).
4. **No bad-record handling.** Send unparseable lines to a dead-letter queue and carry on; alert if the rate is high.

"Run it twice" is not a fix: make reruns safe instead.

</details>

---

## 4. Governance quick fire

A pipeline loads customer emails, purchases and addresses into a lake.

1. Name two quality checks to run at ingest.
2. Which column would you mask for analysts, and how?
3. Which Australian Privacy Principle covers deleting data that's no longer needed?
4. Name one retention rule.

<details>
<summary>Answers</summary>

1. Email format validity; duplicate customer IDs; null rate on the address.
2. The email: hash or tokenise it (still joinable, no identity). Or generalise the street address to a postcode.
3. **APP 11**: destroy or de-identify personal information that is no longer needed.
4. For example: delete browsing logs after 12 months; keep purchase records for 7 years for tax purposes.

Reasonable variants with a clear reason are fine. [Example 09](../examples/09-governance/).

</details>

---

## 5. Lab: measure and clean ten sensor readings

Run in a notebook (Google Colab works; pandas is preinstalled):

```python
import numpy as np
import pandas as pd

df = pd.DataFrame({
    "reading_id": [1, 2, 3, 4, 5, 5, 7, 8, 9, 10],
    "sensor_id": ["S1", "S2", "S1", None, "S3", "S3", "S2", "S1", "S3", "S2"],
    "temperature_c": [21.5, 22.0, np.nan, 23.1, 150.0, 150.0, 21.8, -80.0, 22.4, np.nan],
    "timestamp": pd.to_datetime([
        "2025-03-01 09:00", "2025-03-01 09:05", "2025-03-01 09:10", "2025-03-01 09:15", "2025-03-01 09:20",
        "2025-03-01 09:20", "2025-03-01 09:30", "2025-03-01 09:35", "2025-03-01 09:40", "2025-03-01 09:45"]),
})
```

**A. Measure.** Record:

| Dimension | Measure |
|---|---|
| Completeness | % non-null for `sensor_id` |
| Completeness | % non-null for `temperature_c` |
| Uniqueness | Number of duplicate `reading_id` rows |
| Validity | Number of rows outside −40 to 60 °C |

**B. Clean**: (1) drop duplicate `reading_id`s, (2) remove invalid temperatures, (3) fill missing `sensor_id` with `"UNKNOWN"`. How many rows remain?

**C. Reflect**: which dimension is hardest to fix automatically at scale? Where in a pipeline should these checks run? Is anything wrong that no per-row check can see?

<details>
<summary>Answers</summary>

**A.** `df.notnull().mean() * 100` → sensor_id **90%**, temperature_c **80%**. `df.duplicated(subset="reading_id").sum()` → **1**.
Rows outside −40 to 60 → **3** (150.0 twice, because the duplicate is counted too, and −80.0).

**B.**

```python
clean = df.drop_duplicates(subset="reading_id")
bad = (clean["temperature_c"] < -40) | (clean["temperature_c"] > 60)
clean = clean[~bad]
clean["sensor_id"] = clean["sensor_id"].fillna("UNKNOWN")
len(clean)   # 7
```

**7 rows** remain. If you wrote `clean[clean["temperature_c"].between(-40, 60)]` you get **5**, because NaN isn't between anything,
so the missing temperatures go too. Both are defensible; write down which you meant.

**C.** Accuracy and consistency are hardest: a plausible but wrong value (22.4 °C when it was 25 °C) passes every rule.
Run checks at ingest and on the way to silver, so bad data is caught once, near its source, rather than in every report.
No row check sees that **reading 6 is missing** (09:25), or that filling `sensor_id` with "UNKNOWN" makes completeness 100% without adding information.

Try it interactively on [example 07](../examples/07-data-quality/).

</details>

---

## 6. Kafka partitions and consumers

A topic `taps` has 6 partitions and receives 3 million taps a day, keyed by `card_id`.

1. A consumer group has 4 members. How are partitions assigned, and is the load even?
2. You scale the group to 8 members. What happens?
3. Why key by `card_id` rather than `stop_id` or no key at all?
4. A bug in the silver job double-counted concession fares for a week. The topic keeps 14 days. How do you fix gold?

<details>
<summary>Answers</summary>

1. Two members get 2 partitions, two get 1. Uneven: the two busy members set the pace.
2. Six members get one partition each and **two sit idle**: a group can't use more members than partitions.
3. Order is guaranteed only within a partition; a trip-pairing job needs each card's taps in order, and there are enough cards to spread the load.
   `stop_id` makes busy stops hot partitions; no key loses per-card order.
4. Fix the job, then either reset the group's offsets to the start of the bad week and reprocess (Kappa style), or rebuild the affected
   silver and gold partitions from bronze (lakehouse style). Both are safe only with overwrite writes.

</details>

---

## 7. Coding challenges

Work in `python/` after `python generate_data.py`. Each has a test you can write to prove it.

1. **Average fare per route, correctly.** Write a mapper, combiner and reducer for the mean fare of tap-offs per route using `minibigdata.mapreduce.run`.
   Show that `jobs.wrong_avg_combine` gives a different (wrong) answer, and explain why.
2. **Trips.** Pair each tap-on with the next tap-off by the same card. How many trips per route? What do you do with an unpaired tap-on?
3. **Peak hour.** From `gold/hourly_boardings`, find each route's busiest hour on weekdays and at weekends.
4. **A new quality check.** Add a consistency check: a card can't tap on twice within 60 seconds on different buses. Add it to `quality.tap_checks` with a test.
5. **Retention.** Use `governance.enforce_retention` in dry-run mode to list which bronze partitions a 3-day policy would delete if today were 2026-03-09.
6. **Format experiment.** Change `row_group_size` in `colstore.write_table` from 10,000 to 2,000 and 50,000. What happens to file size and to how many row groups query 2 skips? Why?
7. **Spark.** If you have Spark (Google Colab: `pip install pyspark`), rewrite the silver job's validation and deduplication with DataFrames, partitioned by `event_date`, using dynamic partition overwrite. Do you get 144,503 rows?

---

## 8. Capstone: design the transport authority's platform

A city transport authority collects tap-on and tap-off events (about 3 million a day), bus GPS positions every 10 seconds, timetable CSV
files updated weekly, and free-text customer feedback. It wants a live "next bus" feed, a daily performance report for executives,
and a monthly model that predicts overcrowding.

Write a two-page design that covers:

1. A pipeline table: ingest, raw storage, stream processing, batch processing, serving, orchestration and monitoring, with a component and a reason for each.
2. ETL or ELT for the daily report and for the model.
3. Lambda, Kappa or lakehouse, with one advantage and one drawback of your choice.
4. Three data-quality checks with thresholds and owners.
5. Which columns are personal information, and the control for each role that reads them.

Use the pages as evidence: the numbers in examples 04 to 09 come from a scaled-down version of exactly this system.
