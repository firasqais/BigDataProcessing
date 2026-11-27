"""Generate one week of Harbour City Transit card taps, with realistic problems planted in them.

Harbour City Transit is a fictional bus network: 12 routes, 10 stops each, 20,000 travel cards.
Every trip is a tap-on and a tap-off. Card readers send each tap as one JSON line, and the
lines land in the raw zone grouped by the day they ARRIVED (not the day they happened).

Planted problems, one for each thing a real pipeline has to survive:

  duplicates      readers retry when they don't hear back (same tap_id sent twice)
  malformed       a few lines are cut off mid-write and aren't valid JSON
  schema drift    from Friday, buses with new firmware send "fare" in dollars as text,
                  plus a new "payment_type" field, instead of "fare_cents"
  late data       2% of taps arrive minutes late; one bus is offline on Wednesday afternoon
                  and uploads its taps the next morning
  invalid values  unknown stops, negative fares, a reader whose clock says 2036
  missing values  some taps have no card_id
  inconsistency   some tap-offs are on a different route from their tap-on
  inaccuracy      one reader (BUS-017) charges more than the fare table says

    python generate_data.py            # writes ../data/raw/ and ../data/reference/
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent / "data"
START = datetime(2026, 3, 2)              # Monday 2 March 2026
DAYS = 7
N_ROUTES, STOPS_PER_ROUTE, N_CARDS, N_BUSES = 12, 10, 20_000, 60
BASE_FARE, ZONE_FARE, STOPS_PER_ZONE = 220, 110, 3          # cents


def fare_cents(stops_travelled: int) -> int:
    """The fare table: $2.20 for the first zone, $1.10 for each further zone of 3 stops."""
    zones = 1 + (max(stops_travelled, 1) - 1) // STOPS_PER_ZONE
    return BASE_FARE + ZONE_FARE * (zones - 1)


def reference(rng: random.Random) -> dict:
    routes = [{"route_id": f"R{r:02d}", "name": f"Route {r}", "buses": 5} for r in range(1, N_ROUTES + 1)]
    stops = [{"stop_id": f"S{r:02d}-{s:02d}", "route_id": f"R{r:02d}", "seq": s, "postcode": 2000 + (r * 7 + s) % 40}
             for r in range(1, N_ROUTES + 1) for s in range(1, STOPS_PER_ROUTE + 1)]
    fares = [{"zones": z, "fare_cents": BASE_FARE + ZONE_FARE * (z - 1)} for z in range(1, 5)]
    customers = [{"card_id": f"C{c:05d}", "email": f"rider{c}@example.com",
                  "postcode": 2000 + rng.randrange(40), "concession": rng.random() < 0.18}
                 for c in range(1, N_CARDS + 1)]
    return {"routes": routes, "stops": stops, "fares": fares, "customers": customers}


def trips_for_day(day: int, rng: random.Random):
    """Yield (card, route, on_stop, off_stop, on_time, off_time, bus) for one day."""
    weekday = (START + timedelta(days=day)).weekday() < 5
    n_trips = rng.randint(11_500, 12_500) if weekday else rng.randint(6_000, 7_000)
    hours = list(range(5, 24))
    weights = [(6 if h in (7, 8, 16, 17) else 3 if h in (6, 9, 15, 18) else 1.5) if weekday else
               (1 if h < 9 else 2.5) for h in hours]
    for _ in range(n_trips):
        card = rng.randint(1, N_CARDS)
        route = rng.randint(1, N_ROUTES)
        on = rng.randint(1, STOPS_PER_ROUTE - 1)
        off = rng.randint(on + 1, STOPS_PER_ROUTE)
        hour = rng.choices(hours, weights)[0]
        on_time = START + timedelta(days=day, hours=hour, seconds=rng.randrange(3600))
        off_time = on_time + timedelta(minutes=(off - on) * rng.uniform(2, 3.5))
        bus = (route - 1) * 5 + rng.randrange(5) + 1
        yield card, route, on, off, on_time, off_time, bus


def make_events(rng: random.Random) -> list[dict]:
    events, n = [], 0
    for day in range(DAYS):
        for card, route, on, off, on_time, off_time, bus in trips_for_day(day, rng):
            for kind, stop, t in (("on", on, on_time), ("off", off, off_time)):
                n += 1
                e = {"tap_id": f"T{n:07d}", "card_id": f"C{card:05d}", "event_time": t, "route_id": f"R{route:02d}",
                     "stop_id": f"S{route:02d}-{stop:02d}", "tap_type": kind, "device_id": f"BUS-{bus:03d}"}
                e["fare_cents"] = fare_cents(off - on) if kind == "off" else 0
                events.append(e)
    return events


def plant_problems(events: list[dict], rng: random.Random) -> list[dict]:
    friday = START + timedelta(days=4)
    new_firmware = {f"BUS-{b:03d}" for b in range(1, N_BUSES + 1) if b % 3 == 0}     # a third of buses
    out = []
    for e in events:
        t = e["event_time"]
        # arrival: usually a second or two; 2% are minutes late
        delay = timedelta(seconds=rng.uniform(0.3, 2.5))
        if rng.random() < 0.02:
            delay = timedelta(minutes=rng.uniform(1, 15))
        # BUS-024 is offline on Wednesday afternoon: its taps upload at 06:00 on Thursday
        if e["device_id"] == "BUS-024" and t.date() == (START + timedelta(days=2)).date() and t.hour >= 12:
            delay = (START + timedelta(days=3, hours=6)) - t + timedelta(seconds=rng.uniform(0, 300))
        e["arrival_time"] = t + delay

        r = rng.random()
        if r < 0.003:
            e["card_id"] = None                                   # completeness
        elif r < 0.005:
            e["stop_id"] = "S99-99"                               # validity: unknown stop
        elif r < 0.006 and e["tap_type"] == "off":
            e["fare_cents"] = -e["fare_cents"]                    # validity: negative fare
        elif r < 0.008 and e["tap_type"] == "off":
            other = rng.randint(1, N_ROUTES)                      # consistency: tap-off on another route
            if f"R{other:02d}" != e["route_id"]:
                e["route_id"] = f"R{other:02d}"
                e["stop_id"] = f"S{other:02d}-{rng.randint(1, STOPS_PER_ROUTE):02d}"
        if e["device_id"] == "BUS-017" and e["tap_type"] == "off":
            e["fare_cents"] += 50                                 # accuracy: overcharging reader
        if e["device_id"] == "BUS-051" and t.date() == (START + timedelta(days=5)).date():
            e["event_time"] = t.replace(year=2036)                # validity: clock bug (arrival is still right)

        # schema drift: new firmware from Friday sends dollars as text and a new field
        if e["device_id"] in new_firmware and t >= friday:
            cents = e.pop("fare_cents")
            e["fare"] = f"{cents / 100:.2f}"
            e["payment_type"] = rng.choice(["card", "card", "phone", "watch"])
        out.append(e)
        # duplicates: the reader retries when it doesn't get an acknowledgement
        if rng.random() < 0.015:
            dup = dict(e)
            dup["arrival_time"] = e["arrival_time"] + timedelta(seconds=rng.uniform(5, 60))
            out.append(dup)
    return out


def to_line(e: dict) -> str:
    rec = {k: (v.isoformat(timespec="seconds") if isinstance(v, datetime) else v) for k, v in e.items()}
    return json.dumps(rec, separators=(",", ":"))


def write(events: list[dict], ref: dict, root: Path, rng: random.Random) -> dict:
    raw = root / "raw" / "taps"
    ref_dir = root / "reference"
    ref_dir.mkdir(parents=True, exist_ok=True)
    for name, rows in ref.items():
        with open(ref_dir / f"{name}.csv", "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)

    events.sort(key=lambda e: e["arrival_time"])
    by_day: dict[str, list[str]] = {}
    malformed = 0
    for e in events:
        line = to_line(e)
        if rng.random() < 0.0002:
            line = line[: rng.randint(20, len(line) - 5)]           # cut off mid-write
            malformed += 1
        by_day.setdefault(e["arrival_time"].strftime("%Y-%m-%d"), []).append(line)
    for day, lines in by_day.items():
        folder = raw / f"arrival_date={day}"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "part-000.jsonl").write_text("\n".join(lines) + "\n")
    return {"lines": len(events), "malformed": malformed, "days": sorted(by_day)}


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate the Harbour City Transit tap data.")
    parser.add_argument("--out", default=str(ROOT))
    parser.add_argument("--seed", type=int, default=2026)
    args = parser.parse_args()
    rng = random.Random(args.seed)
    ref = reference(rng)
    events = plant_problems(make_events(rng), rng)
    info = write(events, ref, Path(args.out), rng)
    print(f"{info['lines']:,} tap lines ({info['malformed']} malformed) in {len(info['days'])} arrival-date folders "
          f"under {Path(args.out) / 'raw' / 'taps'}")
    print(f"Reference tables in {Path(args.out) / 'reference'}")


if __name__ == "__main__":
    main()
