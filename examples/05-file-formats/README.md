# 05 · Row and columnar formats

**Concept:** analytics reads a few columns of many rows. Columnar files (Parquet, ORC) store each column together, compress it well,
and keep min/max statistics so whole blocks can be skipped.

On the page:

- a toy table laid out by row and by column, showing which cells a query has to read;
- the transport week as CSV (**13.4 MB**) and columnar (**2.7 MB**), with the size of each column;
- two queries: `AVG(fare_cents) WHERE route_id = 'R07'` reads 207 KB (column pruning); `COUNT(*) WHERE event_date = '2026-03-06'`
  reads 120 KB and skips 12 of 15 row groups (predicate pushdown);
- which format when, and how table formats (Delta Lake, Iceberg, Hudi) build on Parquet.

The columnar writer is `python/minibigdata/colstore.py`: Parquet's ideas in about 150 lines, so you can see them work. Use real Parquet (pyarrow) in practice.

Next: [06 · Reliable pipelines](../06-reliable-pipelines/)
