"""Diff a migrated table against a SAS golden CSV (/data/sas/golden/<lib>__<member>.csv).

Rules: column names compared case-insensitively (order reported, not failed);
dates -> SAS day numbers, timestamps -> SAS seconds; numerics equal when
|a-b| <= abs_tol + rel_tol*|b|; character values compared after SAS trailing-blank
trim; blank == missing for character columns (SAS has no character null).
Columns in `presence_only` (per-run timestamps) are checked for null-pattern only.
Rows are matched by `keys` if given, else by sorting on every compared column.
"""
from __future__ import annotations

import json
import math
from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import types as T

GOLDEN = Path("/data/sas/golden")
_EPOCH = date(1960, 1, 1)
_EPOCH_TS = datetime(1960, 1, 1)


@dataclass
class Diff:
    table: str
    golden: str
    rows_ours: int
    rows_golden: int
    missing_cols: list[str] = field(default_factory=list)
    extra_cols: list[str] = field(default_factory=list)
    order_matches: bool = True
    mismatches: dict[str, int] = field(default_factory=dict)
    examples: list[dict] = field(default_factory=list)
    max_abs_err: float = 0.0

    @property
    def ok(self) -> bool:
        return (self.rows_ours == self.rows_golden and not self.missing_cols and not self.extra_cols
                and not self.mismatches)

    def to_json(self) -> str:
        return json.dumps({**asdict(self), "ok": self.ok}, default=str)


def _to_sas(v, kind):
    if v is None:
        return None
    if kind == "date":
        return float((v - _EPOCH).days)
    if kind == "ts":
        return (v - _EPOCH_TS).total_seconds()
    return v


def _num(s):
    if s is None or (isinstance(s, float) and math.isnan(s)) or str(s).strip() in ("", "."):
        return None
    return float(s)


def compare(df: DataFrame, golden_csv: str | Path, table: str = "", keys: list[str] | None = None,
            rel_tol: float = 1e-9, abs_tol: float = 1e-6, presence_only: tuple[str, ...] = (),
            ignore: tuple[str, ...] = ()) -> Diff:
    golden_csv = Path(golden_csv)
    if not golden_csv.is_absolute():
        golden_csv = GOLDEN / golden_csv
    g = pd.read_csv(golden_csv, dtype=str, keep_default_na=False)
    gcols = [c.upper() for c in g.columns]
    g.columns = gcols
    kinds = {}
    for f in df.schema:
        t = f.dataType
        kinds[f.name.upper()] = ("date" if isinstance(t, T.DateType) else "ts" if isinstance(t, T.TimestampType)
                                 else "num" if isinstance(t, T.NumericType) else "str")
    ours_cols = list(kinds)
    ign = {c.upper() for c in ignore}
    d = Diff(table=table, golden=golden_csv.name, rows_ours=0, rows_golden=len(g),
             missing_cols=[c for c in gcols if c not in kinds and c not in ign],
             extra_cols=[c for c in ours_cols if c not in gcols and c not in ign],
             order_matches=[c for c in ours_cols if c in gcols] == [c for c in gcols if c in kinds])
    cols = [c for c in gcols if c in kinds and c not in ign]
    rows = df.select(*[df.columns[[x.upper() for x in df.columns].index(c)] for c in cols]).collect()
    d.rows_ours = len(rows)
    pres = {c.upper() for c in presence_only}

    def norm_ours(r):
        out = []
        for c, v in zip(cols, r):
            k = kinds[c]
            v = _to_sas(v, k) if k in ("date", "ts") else v
            if c in pres:
                out.append(v is not None)
            elif k == "str":
                out.append("" if v is None else str(v).rstrip())
            else:
                out.append(None if v is None or (isinstance(v, float) and math.isnan(v)) else float(v))
        return out

    def norm_gold(r):
        out = []
        for c in cols:
            v = r[c]
            if c in pres:
                out.append(str(v).strip() not in ("", "."))
            elif kinds[c] == "str":
                out.append(str(v).rstrip())
            else:
                out.append(_num(v))
        return out

    o = [norm_ours(r) for r in rows]
    gg = [norm_gold(r) for _, r in g.iterrows()]
    kidx = [cols.index(k.upper()) for k in keys] if keys else list(range(len(cols)))

    def sk(row):
        return tuple((0, "") if row[i] is None else (1, round(row[i], 6) if isinstance(row[i], float) else row[i])
                     for i in kidx)
    o.sort(key=sk)
    gg.sort(key=sk)
    for a, b in zip(o, gg):
        for i, c in enumerate(cols):
            x, y = a[i], b[i]
            if isinstance(x, float) or isinstance(y, float):
                bad = (x is None) != (y is None) or (x is not None and abs(x - y) > abs_tol + rel_tol * abs(y))
                if x is not None and y is not None:
                    d.max_abs_err = max(d.max_abs_err, abs(x - y))
            else:
                bad = x != y
            if bad:
                d.mismatches[c] = d.mismatches.get(c, 0) + 1
                if len(d.examples) < 10:
                    d.examples.append({"col": c, "ours": x, "golden": y,
                                       "key": [a[j] for j in kidx[:3]]})
    return d
