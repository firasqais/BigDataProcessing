# 06 · Pipelines that survive real data

**Concept:** keep raw data untouched, make every write idempotent, never drop a record silently, partition by event time,
fail loudly on unknown schema changes, record lineage.

On the page:

- the bronze → silver → gold lake as an animated diagram, with the dead-letter queue and quarantine;
- follow one record: normal, duplicate, schema drift, malformed, and each quarantine reason;
- crash halfway and retry: with **append**, three days show double revenue ($94,671 that never happened); with **overwrite**, every day is correct and a third run changes nothing;
- late data: BUS-024's Wednesday taps arrive on Thursday (−207 / +207), and what a backfill must rebuild;
- schema drift: strict mode stops the job; an explicit mapping handles the 16,885 changed records;
- retry vs backfill, and an Airflow sketch.

Every number comes from `python/run_pipeline.py`.

Next: [07 · Data quality](../07-data-quality/)
