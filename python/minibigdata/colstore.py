"""A Parquet-like columnar file, small enough to read.

Layout of one file:

    [row group 0: column A bytes][column B bytes]...[row group 1: ...]...[footer JSON][footer length]

* Rows are cut into ROW GROUPS (e.g. 10,000 rows each).
* Inside a row group, each COLUMN is stored separately and compressed on its own
  (values of one type compress well together).
* The FOOTER records where every column chunk is, and its MIN and MAX.

So a query can read only the columns it needs (column pruning) and skip row groups whose
min/max show they can't match the filter (predicate pushdown). read() reports how many bytes it
actually touched, so you can compare with reading a whole CSV.

Real Parquet adds encodings (dictionary, run-length), nested types and much more; the two ideas
that make it fast for analytics are the same.
"""

from __future__ import annotations

import io
import json
import struct
import zlib
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd

OPS = {"==": lambda a, b: a == b, "!=": lambda a, b: a != b, "<": lambda a, b: a < b,
       "<=": lambda a, b: a <= b, ">": lambda a, b: a > b, ">=": lambda a, b: a >= b}


def _encode(series: pd.Series) -> bytes:
    buf = io.BytesIO()
    if pd.api.types.is_numeric_dtype(series) or pd.api.types.is_bool_dtype(series):
        np.save(buf, series.to_numpy(), allow_pickle=False)
    else:                                                   # text: fixed-width unicode
        np.save(buf, series.astype(str).to_numpy().astype("U"), allow_pickle=False)
    return zlib.compress(buf.getvalue(), 6)


def _decode(raw: bytes) -> np.ndarray:
    return np.load(io.BytesIO(zlib.decompress(raw)), allow_pickle=False)


def _stat(v):
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, (np.floating,)):
        return float(v)
    if isinstance(v, (pd.Timestamp, np.datetime64)):
        return str(pd.Timestamp(v))
    return v if isinstance(v, (int, float, str)) else str(v)


def write_table(df: pd.DataFrame, path: str | Path, row_group_size: int = 10_000) -> dict:
    """Write df as a columnar file. Returns the footer."""
    footer = {"columns": list(df.columns), "dtypes": {c: str(df[c].dtype) for c in df.columns},
              "rows": len(df), "row_groups": []}
    with open(path, "wb") as fh:
        for start in range(0, len(df), row_group_size):
            chunk = df.iloc[start:start + row_group_size]
            rg = {"rows": len(chunk), "columns": {}}
            for c in df.columns:
                raw = _encode(chunk[c])
                col = chunk[c].dropna()
                rg["columns"][c] = {"offset": fh.tell(), "length": len(raw),
                                    "min": _stat(col.min()) if len(col) else None,
                                    "max": _stat(col.max()) if len(col) else None}
                fh.write(raw)
            footer["row_groups"].append(rg)
        blob = json.dumps(footer).encode()
        fh.write(blob)
        fh.write(struct.pack("<I", len(blob)))
    return footer


def read_footer(path: str | Path) -> dict:
    with open(path, "rb") as fh:
        fh.seek(-4, 2)
        n = struct.unpack("<I", fh.read(4))[0]
        fh.seek(-4 - n, 2)
        return json.loads(fh.read(n))


@dataclass
class ReadStats:
    bytes_read: int
    file_bytes: int
    row_groups_read: int
    row_groups_skipped: int
    columns_read: list[str]
    groups_read: list[int] = field(default_factory=list)

    @property
    def fraction_read(self) -> float:
        return self.bytes_read / self.file_bytes


def _may_match(stats: dict, op: str, value) -> bool:
    lo, hi = stats["min"], stats["max"]
    if lo is None:
        return False
    if op == "==":
        return lo <= value <= hi
    if op in ("<", "<="):
        return OPS[op](lo, value)
    if op in (">", ">="):
        return OPS[op](hi, value)
    return True                                             # "!=" can't skip anything


def read_table(path: str | Path, columns: list[str] | None = None,
               filters: list[tuple[str, str, object]] | None = None) -> tuple[pd.DataFrame, ReadStats]:
    """Read only the needed columns of only the row groups that can match the filters."""
    footer = read_footer(path)
    filters = filters or []
    wanted = list(columns or footer["columns"])
    needed = list(dict.fromkeys(wanted + [c for c, _, _ in filters]))
    file_bytes = Path(path).stat().st_size
    parts, groups, bytes_read, read_rg, skipped = [], [], 0, 0, 0
    with open(path, "rb") as fh:
        for i, rg in enumerate(footer["row_groups"]):
            if not all(_may_match(rg["columns"][c], op, v) for c, op, v in filters):
                skipped += 1                                # predicate pushdown: skip the whole row group
                continue
            read_rg += 1
            groups.append(i)
            data = {}
            for c in needed:                                # column pruning: only these chunks
                meta = rg["columns"][c]
                fh.seek(meta["offset"])
                data[c] = _decode(fh.read(meta["length"]))
                bytes_read += meta["length"]
            part = pd.DataFrame(data)
            for c, op, v in filters:
                part = part[OPS[op](part[c], v)]
            parts.append(part[wanted])
    df = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=wanted)
    return df, ReadStats(bytes_read, file_bytes, read_rg, skipped, needed, groups)
