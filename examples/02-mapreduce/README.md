# 02 · MapReduce, step by step

**Concept:** map emits key–value pairs, the shuffle groups them by key across the whole cluster, reduce aggregates each group.
Everything that makes a job fast or slow happens in the shuffle.

On the page:

- an animated map → combine → partition → shuffle → reduce diagram;
- an editable word-count trace: type your own lines, change the number of reducers, switch the combiner on and off;
- revenue per route on the transport week: **72,231** records shuffled without a combiner, **96** with one;
- skew: keyed by `tap_type`, two of six reducers get all 144,503 taps (skew 3.0); with 32 salts the load spreads (skew 1.22);
- the same job in Spark.

The numbers come from `python/minibigdata/mapreduce.py`, a small in-process MapReduce you can read in one sitting.

Next: [03 · Engines](../03-engines/)
