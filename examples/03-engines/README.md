# 03 · MapReduce, Spark and Flink

**Concept:** all three distribute the same map–shuffle–reduce idea. They differ in where intermediate data lives (disk or memory)
and when processing happens (on a pile of data, or as each event arrives).

On the page:

- three animated diagrams: MapReduce writing to HDFS between jobs, Spark's DAG with a cached dataset, Flink's always-on operators with keyed state;
- a measured iterative job (k-means on 200,000 points, 10 iterations) run MapReduce-style (re-read and re-parse every iteration) and Spark-style (parse once, keep in memory);
- a comparison table and guidance on when each fits.

The timings are measured on the machine that built the page (`python/minibigdata/iterative.py`) and vary from run to run;
on one laptop the gap is about 2×, far smaller than on a cluster where every write is replicated across the network.

Next: [04 · Ingestion](../04-ingestion/)
