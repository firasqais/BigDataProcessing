"""minibigdata: small, readable versions of the systems a big data pipeline is built from.

    mapreduce   map, combine, partition, shuffle, reduce, with statistics for every phase
    log         a Kafka-like log: topics, partitions, keys, consumer groups, offsets, replay
    colstore    a Parquet-like columnar file: row groups, per-column compression, min/max statistics
    pipeline    a bronze -> silver -> gold lake with idempotent writes, a dead-letter queue and lineage
    quality     checks for the six data-quality dimensions
    governance  masking, tokenising, role-based column access and retention
    iterative   why keeping data in memory between iterations (Spark) beats re-reading it (MapReduce)

Each one is small enough to read in a sitting. None is meant for production.
"""
