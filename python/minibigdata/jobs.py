"""Example MapReduce jobs. Top-level functions, so they also run with workers > 1."""

from __future__ import annotations

import random
import re


# ---- Word count ----
def wc_map(line: str):
    for word in re.findall(r"[a-z0-9']+", line.lower()):
        yield word, 1


def wc_reduce(word, counts):
    yield word, sum(counts)


wc_combine = wc_reduce          # summing is associative and commutative, so the reducer can be the combiner


# ---- Revenue per route from tap records (dicts) ----
def revenue_map(tap: dict):
    if tap.get("tap_type") == "off" and tap.get("fare_cents") is not None:
        yield tap["route_id"], (tap["fare_cents"], 1)


def revenue_combine(route, pairs):
    yield route, (sum(p[0] for p in pairs), sum(p[1] for p in pairs))


def revenue_reduce(route, pairs):
    total, trips = sum(p[0] for p in pairs), sum(p[1] for p in pairs)
    yield route, {"revenue_cents": total, "trips": trips, "avg_fare_cents": round(total / trips, 1)}


# ---- Average: why the combiner must emit (sum, count), not an average ----
def avg_map(tap: dict):
    if tap.get("tap_type") == "off" and tap.get("fare_cents") is not None:
        yield tap["route_id"], tap["fare_cents"]


def wrong_avg_combine(route, fares):
    yield route, sum(fares) / len(fares)          # an average of averages: wrong when splits differ in size


def avg_reduce(route, values):
    yield route, sum(values) / len(values)


# ---- Inverted index: which routes serve each postcode? ----
def index_map(stop: dict):
    yield stop["postcode"], stop["route_id"]


def index_reduce(postcode, routes):
    yield postcode, sorted(set(routes))


# ---- Reduce-side join: taps with their stop's postcode ----
def join_map(record: tuple):
    source, row = record                        # ("stop", {...}) or ("tap", {...})
    yield row["stop_id"], (source, row)


def join_reduce(stop_id, tagged):
    stops = [r for s, r in tagged if s == "stop"]
    postcode = stops[0]["postcode"] if stops else None
    for source, row in tagged:
        if source == "tap":
            yield row["tap_id"], {**row, "postcode": postcode}


# ---- Skew and salting: counting by a key with very few values ----
SALTS = 32


def count_map(key: str):
    yield key, 1


def salted_map(key: str):
    # spread each key over SALTS sub-keys, e.g. "off#0" ... "off#31", so many reducers share the work
    yield f"{key}#{random.randrange(SALTS)}", 1


def unsalt_map(pair):
    # second, tiny job: strip the salt and add the partial counts back together
    key, count = pair
    yield key.split("#")[0], count
