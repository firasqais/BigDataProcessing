# 07 · Data quality

**Concept:** six dimensions (completeness, uniqueness, validity, consistency, timeliness, accuracy), each a check with a threshold
and an owner.

On the page:

- the six dimensions with a transport example of each;
- the scorecard for the week's 147,702 parsed taps, with an adjustable alert threshold;
- a lab on ten sensor readings: measure, then drop duplicates, remove invalid temperatures and fill missing sensor IDs, with the matching
  pandas code and the traps (NaN handling gives 7 or 5 rows; filling a column makes completeness meaningless);
- where checks belong in a pipeline, and tools that run them at scale.

The checks are in `python/minibigdata/quality.py`.

Next: [08 · Architectures](../08-architectures/)
