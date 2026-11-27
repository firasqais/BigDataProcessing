# 04 · Ingestion and Kafka

**Concept:** a topic is a replicated, append-only log split into partitions. The partition key decides load balance and ordering;
a consumer group shares partitions among its members; offsets make replay possible.

On the page:

- where Kafka sits between producers (readers, GPS, change data capture) and independent consumer groups;
- a live topic with 6 partitions: produce taps keyed by `card_id`, by `tap_type` or with no key; track one card; change the
  consumer-group size from 1 to 8 (members beyond 6 sit idle); consume, commit and replay from offset 0;
- the full week produced to 6 partitions: even by `card_id`, two hot partitions by `tap_type`;
- other ingestion routes: CDC, NiFi, Flume, Sqoop (retired to the Apache Attic in 2021), scheduled pulls.

The Python version is `python/minibigdata/log.py`.

Next: [05 · File formats](../05-file-formats/)
