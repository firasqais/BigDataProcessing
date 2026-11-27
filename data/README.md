# Data

The data is generated, not committed. From `python/`:

```bash
python generate_data.py        # a few seconds; seeded, so everyone gets the same week
```

This writes:

```text
data/
├── raw/taps/arrival_date=2026-03-02/part-000.jsonl     one folder per day the lines ARRIVED (8 folders)
│   …                                                   147,729 JSON lines in total
└── reference/
    ├── routes.csv        12 routes
    ├── stops.csv         120 stops (10 per route)
    ├── fares.csv         the fare for each number of zones
    └── customers.csv     20,000 cards with a fictional email, postcode and concession flag
```

## Harbour City Transit

A fictional bus network, one week from Monday 2 March 2026. Every trip is a tap-on and a tap-off; a fare of $2.20 plus $1.10 for each
extra zone of three stops is charged on tap-off. A tap looks like this:

```json
{"tap_id":"T0005870","card_id":"C17645","event_time":"2026-03-02T05:09:42","route_id":"R12","stop_id":"S12-05",
 "tap_type":"off","device_id":"BUS-060","fare_cents":330,"arrival_time":"2026-03-02T05:09:43"}
```

## What's wrong with it, on purpose

| Problem | Where | What the pipeline does |
|---|---|---|
| Duplicates | 1.5% of taps resent by readers | Deduplicate by `tap_id` (2,139 removed) |
| Malformed lines | 27 lines cut off mid-write | Dead-letter queue |
| Schema drift | From Friday, buses whose number is divisible by 3 send `"fare": "3.30"` and `payment_type` | Strict mode stops; explicit mapping converts 16,885 records |
| Late data | 2% of taps a few minutes late; BUS-024 offline on Wednesday afternoon, uploads at 06:00 Thursday | Partition by event date; rebuild touched partitions |
| Missing values | Some taps have no `card_id` | Quarantine (434) |
| Invalid values | Stop `S99-99`; negative fares; BUS-051's clock set to 2036 on Saturday | Quarantine (307, 75, 244) |
| Inconsistency | Some tap-offs on a different route from their tap-on | Reported (353) |
| Inaccuracy | BUS-017 charges 50c too much on tap-off | Reported: only the fleet team can fix the reader |

Everything is fictional. The emails use the reserved `example.com` domain.
