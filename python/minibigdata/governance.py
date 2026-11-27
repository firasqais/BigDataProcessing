"""Governance controls you can apply in code: mask, tokenise, hash, generalise, restrict, retain.

Which control to use depends on what analysts still need:

    mask_card("C01234")            -> "C***34"      people can recognise it, can't use it
    tokenise("C01234", key)        -> "tok_9f2c…"   same input, same token: still joinable, not reversible without the key
    hash_email("a@b.com", salt)    -> "3e1a…"       one-way; joinable if everyone uses the same salt
    generalise_postcode(2042)      -> "20xx"        less precise, much harder to re-identify
    generalise_time(ts, "hour")    -> 08:00          the same for timestamps

Australian Privacy Principles (APPs) that bite in a pipeline:
    APP 3   collect only what's reasonably necessary
    APP 6   use it only for the purpose it was collected for
    APP 8   care before it leaves Australia (e.g. an overseas cloud region)
    APP 11  keep it secure, and destroy or de-identify it when no longer needed
"""

from __future__ import annotations

import hashlib
import hmac
import shutil
from datetime import date, timedelta
from pathlib import Path

import pandas as pd


def mask_card(card_id: str | None) -> str | None:
    if not isinstance(card_id, str):
        return card_id
    return card_id[0] + "*" * (len(card_id) - 3) + card_id[-2:]


def tokenise(value: str | None, key: bytes) -> str | None:
    """Keyed hash (HMAC-SHA256). Deterministic, so tables can still be joined on the token."""
    if not isinstance(value, str):
        return value
    return "tok_" + hmac.new(key, value.encode(), hashlib.sha256).hexdigest()[:16]


def hash_email(email: str | None, salt: str) -> str | None:
    if not isinstance(email, str):
        return email
    return hashlib.sha256((salt + email.strip().lower()).encode()).hexdigest()[:16]


def generalise_postcode(postcode) -> str:
    s = str(postcode)
    return s[:2] + "xx"


def generalise_time(ts: pd.Series, unit: str = "h") -> pd.Series:
    return pd.to_datetime(ts).dt.floor(unit)


# Which columns each role may see, and in what form
POLICY = {
    "data_engineer": {"card_id": "tokenise", "email": "hash", "postcode": "raw", "event_time": "raw"},
    "analyst": {"card_id": "tokenise", "email": "drop", "postcode": "generalise", "event_time": "hour"},
    "public_dashboard": {"card_id": "drop", "email": "drop", "postcode": "generalise", "event_time": "hour"},
}


def apply_policy(df: pd.DataFrame, role: str, key: bytes, salt: str) -> pd.DataFrame:
    """Return the view of df that `role` is allowed to see."""
    out = df.copy()
    for column, rule in POLICY[role].items():
        if column not in out:
            continue
        if rule == "drop":
            out = out.drop(columns=column)
        elif rule == "tokenise":
            out[column] = out[column].map(lambda v: tokenise(v, key))
        elif rule == "hash":
            out[column] = out[column].map(lambda v: hash_email(v, salt))
        elif rule == "generalise":
            out[column] = out[column].map(generalise_postcode)
        elif rule == "hour":
            out[column] = generalise_time(out[column]).dt.strftime("%Y-%m-%d %H:00")
    return out


def enforce_retention(table_dir: str | Path, key: str, keep_days: int, today: date, dry_run: bool = True) -> list[str]:
    """Delete date partitions older than keep_days (APP 11). Returns the partitions affected."""
    cutoff = today - timedelta(days=keep_days)
    expired = []
    for folder in sorted(Path(table_dir).glob(f"{key}=*")):
        day = date.fromisoformat(folder.name.split("=", 1)[1])
        if day < cutoff:
            expired.append(folder.name)
            if not dry_run:
                shutil.rmtree(folder)
    return expired


def lineage_graph(entries: list[dict]) -> dict:
    """Collapse per-partition lineage entries into a table-level graph: {output_table: {inputs, rows}}."""
    graph: dict[str, dict] = {}
    for e in entries:
        table = e["output"].rsplit("/", 1)[0] if "=" in e["output"] else e["output"]
        node = graph.setdefault(table, {"inputs": set(), "rows": 0, "writes": 0, "steps": set()})
        node["inputs"].update(i.rsplit("/", 1)[0] if "=" in i else i for i in e["inputs"])
        node["rows"] += e["rows"]
        node["writes"] += 1
        node["steps"].add(e["step"])
    return {t: {**v, "inputs": sorted(v["inputs"]), "steps": sorted(v["steps"])} for t, v in graph.items()}
