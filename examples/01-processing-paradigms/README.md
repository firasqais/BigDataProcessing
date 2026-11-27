# 01 · Batch, micro-batch or stream?

**Concept:** choose the slowest paradigm that still meets the requirement. Faster costs more: state, late data and harder debugging.

On the page:

- an animated diagram of the three paradigms side by side;
- a comparison table (input, latency, tools, what each is good for, the hard part, cost);
- seven scenarios to classify, with feedback on each choice;
- a delivery-guarantee simulation: what at-most-once, at-least-once and "exactly-once" (at-least-once plus idempotent writes) do when a tap is retried.

For windows, watermarks and late data in a stream, see the companion project **Mining Data Streams**.

Next: [02 · MapReduce](../02-mapreduce/)
