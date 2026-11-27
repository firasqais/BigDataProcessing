# Big Data Processing

**Follow one tap from the card reader to the board report.** Harbour City Transit, a fictional bus network, records 147,729 card taps in a week.
Some are sent twice, some are cut off mid-write, a firmware update changes the schema on Friday, a bus goes offline on Wednesday, and one
reader's clock says 2036. This project takes that week through every decision a big data pipeline has to make, and shows what each choice
does to the numbers.

![Interactive pages](https://img.shields.io/badge/pages-D3%20v7-f9a03c)
![Python](https://img.shields.io/badge/python-numpy%20%2B%20pandas-3776ab)
![Tests](https://img.shields.io/badge/tests-pytest-0a9edc)
![Licence: MIT](https://img.shields.io/badge/licence-MIT-blue)

## What's in it

- **Nine interactive pages** (D3, no build step) with animated block-and-arrow diagrams that show data moving between components, and
  controls you can drive: a word-count tracer, a Kafka topic, a crash-and-retry drill, role-based views of personal data.
- **`minibigdata`**: a small MapReduce, a Kafka-like log, a Parquet-like columnar file and a medallion lake, in readable, tested Python.
  No cluster or Java needed, so you can see every mechanism work.
- **One pipeline run** that reproduces every number on the pages, including the failure drills.
- **Docs and exercises**: a cheat sheet with Spark and Kafka equivalents, pen-and-paper problems with answers, a data-quality lab,
  coding challenges and a design capstone.

## The journey

| # | Step | Example | What you'll see |
|---|---|---|---|
| 01 | Choose | [Batch, micro-batch or stream?](examples/01-processing-paradigms/) | Seven scenarios; at-most-once, at-least-once and exactly-once effect |
| 02 | Process | [MapReduce](examples/02-mapreduce/) | A combiner cuts the shuffle from 72,231 records to 96; salting spreads a hot key (skew 3.0 → 1.22) |
| 03 | Process | [MapReduce, Spark and Flink](examples/03-engines/) | Disk between steps vs a cached DAG vs always-on operators, measured on k-means |
| 04 | Ingest | [Ingestion and Kafka](examples/04-ingestion/) | Partition keys, consumer groups, idle members, lag and replay |
| 05 | Store | [Row and columnar formats](examples/05-file-formats/) | CSV 13.4 MB vs columnar 2.7 MB; a query reads 120 KB and skips 12 of 15 row groups |
| 06 | Keep it correct | [Reliable pipelines](examples/06-reliable-pipelines/) | Bronze/silver/gold; an appending retry invents $94,671, an overwriting one invents nothing |
| 07 | Trust | [Data quality](examples/07-data-quality/) | Six dimensions as checks; a cleaning lab where two reasonable lines give 7 or 5 rows |
| 08 | Design | [Architectures](examples/08-architectures/) | ETL vs ELT; Lambda, Kappa and the lakehouse |
| 09 | Govern | [Governance and privacy](examples/09-governance/) | Four role views of one table, the pipeline's lineage graph, retention, the APPs |

## Quick start

**The pages:** open `index.html` in a browser. Every page works straight from disk (D3 loads from the jsDelivr CDN).

**The Python:**

```bash
cd python
pip install -r requirements.txt
python generate_data.py      # the seeded week of taps, in a few seconds
python run_pipeline.py       # the whole pipeline, quality report, lineage and failure drills (~20 s)
pytest                       # 22 tests, including every reference number
```

```text
SILVER   parsed 147,702 | dead-letter 27 | quarantined 1,060 | duplicates removed 2,139 | schema-mapped 16,885 | written 144,503
...
FAILURE DRILLS (crash after 3 silver partitions, then retry)
  append writes:    weekly revenue $287,151.80
  overwrite writes: weekly revenue $192,480.90  (correct: $192,480.90)
```

**Online:** enable GitHub Pages (Settings → Pages → Deploy from branch → `main` / root). The included workflow runs the tests on every push.

## Six habits the project keeps coming back to

1. **Choose the slowest paradigm that meets the requirement.** Streaming costs state, late data and harder debugging.
2. **Move less data.** Combiners, partition keys, columnar files and partition pruning all win by not reading or shuffling bytes.
3. **Keep raw data untouched.** Then any bug can be fixed by reprocessing.
4. **Make every write idempotent.** Retries and backfills happen; they must not double-count.
5. **Never drop a record silently.** Dead-letter what can't be parsed, quarantine what breaks a rule, and count both.
6. **Know who owns each dataset, who may see it, how long it's kept, and where it came from.**

## Project structure

```text
.
├── index.html                       Landing page
├── assets/                          Shared styles, the animated diagram helper, chart helpers,
│                                    and pipeline-data.js (results of the Python, generated)
├── examples/NN-topic/               index.html + chart.js + README.md for each page
├── python/
│   ├── minibigdata/                 mapreduce, jobs, iterative, log, colstore, pipeline, quality, governance
│   ├── generate_data.py             the seeded week of taps, with planted problems
│   ├── run_pipeline.py              ingest → bronze → silver → gold, quality, lineage, failure drills
│   ├── experiments.py               MapReduce, engines, partitioning and format measurements
│   ├── build_web_data.py            regenerates assets/pipeline-data.js
│   └── tests/                       pytest
├── docs/                            cheat sheet (with Spark and Kafka), references
├── exercises/                       problems with answers, a lab, coding challenges, a capstone
├── data/                            how to generate the data (the data itself isn't committed)
└── .github/workflows/               runs the tests on GitHub
```

## Credits

Created by **Firas Al-Doghman**, adapted from his teaching materials for an undergraduate big data unit.
The main sources are Kleppmann (2017), Marz and Warren (2015), Narkhede, Shapira and Palino (2017), White (2015) and the OAIC's
Australian Privacy Principles; see [docs/references.md](docs/references.md).

Companion projects: **Mining Data Streams** goes deeper into windows, watermarks and streaming algorithms; **D3 Interactive Visualisation**
teaches the D3 used on these pages.

## Licence

Code is released under the [MIT Licence](LICENSE). The data is fictional and free to reuse.
