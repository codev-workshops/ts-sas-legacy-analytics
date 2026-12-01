"""Record the regression spec from the SAS golden outputs.

Reads every CSV in the golden directory and writes, per dataset: column
names in order, inferred types, row count, a column-wise null count and an
order-independent SHA-256 checksum (rows normalised, sorted, hashed). The
result (golden_spec.json + golden_baseline.md) is what later phases diff
their PySpark outputs against.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import pandas as pd


def _checksum(df: pd.DataFrame) -> str:
    rows = sorted("\x1f".join("" if pd.isna(v) else str(v) for v in r) for r in df.itertuples(index=False))
    return hashlib.sha256("\n".join(rows).encode()).hexdigest()


# Run-time columns (the wall clock of the SAS run) are left out of the sha256
# so the checksum reproduces across harness runs (Phase 0 tester finding D1).
VOLATILE_COLUMNS = {"LOAD_TIMESTAMP", "SCORE_TIMESTAMP"}


def profile(path: Path) -> dict:
    df = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])
    typed = pd.read_csv(path)
    volatile = sorted(c for c in df.columns if c.upper() in VOLATILE_COLUMNS)
    return {
        "volatile_columns": volatile,
        "file": path.name,
        "n_rows": len(df),
        "columns": list(df.columns),
        "dtypes": {c: str(t) for c, t in typed.dtypes.items()},
        "null_counts": {c: int(df[c].isna().sum()) for c in df.columns},
        "sha256": _checksum(df.drop(columns=volatile)),
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--golden", default="/data/sas/golden")
    ap.add_argument("--out", default=str(Path(__file__).resolve().parents[1] / "tests" / "golden_spec"))
    a = ap.parse_args()
    golden, out = Path(a.golden), Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    spec = {p.stem: profile(p) for p in sorted(golden.glob("*.csv"))}
    manifest = golden / "manifest.json"
    meta = json.loads(manifest.read_text()) if manifest.exists() else {}
    (out / "golden_spec.json").write_text(json.dumps({"manifest": meta, "datasets": spec}, indent=2, sort_keys=True))
    lines = ["# SAS golden baseline", "", f"Source: `{golden}`  ", f"Estate commit: `{meta.get('estate_commit', 'n/a')}`  ",
             f"Business date: `{meta.get('business_date', 'n/a')}`", "",
             "| Dataset | Rows | Columns | SHA-256 (order-independent) |", "|---|---:|---:|---|"]
    for k, v in spec.items():
        lines.append(f"| `{k}` | {v['n_rows']} | {len(v['columns'])} | `{v['sha256'][:16]}…` |")
    (out / "golden_baseline.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
