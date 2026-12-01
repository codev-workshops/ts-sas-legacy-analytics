"""Phase 4 harness: run the banking pipeline on a fresh lakehouse, then the report jobs,
and check the report tables and the exported workbooks.

    LAKEHOUSE_ROOT=/tmp/p4lh python -m migration.scripts.run_phase4 [--no-seed] [--json out.json]

* REPORTS.CUSTOMER_PNL / SEGMENT_PROFITABILITY / BRANCH_PROFITABILITY vs the independent
  reference (/data/sas/golden/reference; OpenSAS cannot run customer_profitability).
* REG_REPORT_yyyymm.xlsx: sheet names/order, header, every cell (order-sensitive) vs the SAS
  harness's own export files (/data/sas/golden/exports, written by `golden_exports`), with
  GX-001 for LLP NPL_COVERAGE_PCT; dollar/percent columns carry a number format.
* PROFITABILITY_yyyymm.xlsx sheet By_Segment vs the reference SEGMENT_PROFITABILITY.
"""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

from migration.config.settings import load_settings
from migration.config.sources import read_table
from migration.config.spark import get_spark
from migration.scripts.compare_golden import compare
from migration.scripts.run_phase3 import REFERENCE, run_banking, seed
from migration.utils.export import read_xlsx

EXPORTS = Path("/data/sas/golden/exports")
REPORTS = {"reports__customer_pnl": ("REPORTS.CUSTOMER_PNL", ["CUSTOMER_ID"]),
           "reports__segment_profitability": ("REPORTS.SEGMENT_PROFITABILITY", ["CUSTOMER_SEGMENT"]),
           "reports__branch_profitability": ("REPORTS.BRANCH_PROFITABILITY", ["BRANCH_ID", "REGION_CODE"])}


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


BUCKETS = ["Current", "1-29", "30-59", "60-89", "90-119", "120-179", "180+"]


def gx002_order(ehdr, erows):
    """GX-002: in a grouped query OpenSAS ignores `order by ..., case when calculated DELINQ_BUCKET
    = ...` and leaves the buckets in text order; the same ORDER BY without GROUP BY sorts correctly
    (docker/sas/probe_calculated_orderby.sas). SAS 9.4 sorts by the CASE rank, so re-sort the
    golden rows that way; the values are compared unchanged."""
    i = {c: ehdr.index(c) for c in ("ACCOUNT_TYPE", "REGION_CODE", "DELINQ_BUCKET")}
    rank = {b: n for n, b in enumerate(BUCKETS)}
    return sorted(erows, key=lambda r: (r[i["ACCOUNT_TYPE"]], r[i["REGION_CODE"]],
                                        rank.get(r[i["DELINQ_BUCKET"]], len(BUCKETS))))


def check_sheet(xlsx: Path, sheet: str, expected_csv: Path, gx001: bool = False, money=(), resort=None) -> dict:
    from openpyxl import load_workbook
    res = {"check": f"{xlsx.name}[{sheet}]", "expected": str(expected_csv), "problems": []}
    hdr, rows = read_xlsx(xlsx, sheet)
    with open(expected_csv, newline="") as f:
        exp = list(csv.reader(f))
    ehdr, erows = exp[0], exp[1:]
    if resort:
        erows = resort(ehdr, erows)
        res["expected"] += f" (+{resort.__name__})"
    if hdr != ehdr:
        res["problems"].append(f"header {hdr} != {ehdr}")
    if len(rows) != len(erows):
        res["problems"].append(f"rows {len(rows)} != {len(erows)}")
    bad = 0
    for i, (r, e) in enumerate(zip(rows, erows)):
        e = dict(zip(ehdr, e))
        if gx001 and _num(e["NPL_BALANCE"]):
            e["NPL_COVERAGE_PCT"] = str(float(e["TOTAL_ALLOWANCE"]) / float(e["NPL_BALANCE"]) * 100)
        for c, v in zip(hdr, r):
            ev = e.get(c, "")
            if _num(ev) is not None or (ev == "" and isinstance(v, (int, float))):
                x, y = _num(v), _num(ev)
                ok = (x is None and y is None) or (x is not None and y is not None and
                                                   abs(x - y) <= 1e-6 * max(1.0, abs(y)))
            else:
                ok = (str(v).strip() if v is not None else "") == ev.strip()
            if not ok:
                bad += 1
                if bad <= 5:
                    res["problems"].append(f"row {i + 2} {c}: {v!r} != {ev!r}")
    ws = load_workbook(xlsx)[sheet]
    for j, c in enumerate(hdr, 1):
        if c in money and ws.max_row > 1 and "$" not in ws.cell(2, j).number_format:
            res["problems"].append(f"{c} has no currency number format")
    res["ok"] = not res["problems"]
    return res


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-seed", action="store_true")
    ap.add_argument("--json")
    args = ap.parse_args()
    settings = load_settings()
    if not args.no_seed:
        seed(settings)
    spark = get_spark(settings)
    out_dir = Path(settings.lakehouse) / "_reports"
    from migration.jobs.reports import customer_profitability, regulatory_report_export
    stats = run_banking(spark, settings)
    stats["regulatory_report_export"] = regulatory_report_export.run(spark, settings, out_dir=out_dir)
    stats["customer_profitability"] = customer_profitability.run(spark, settings, out_dir=out_dir)
    ym = settings.prev_ym
    diffs = [json.loads(compare(read_table(spark, settings, t), REFERENCE / f"{g}.csv", table=t, keys=k).to_json())
             for g, (t, k) in REPORTS.items()]
    reg = out_dir / f"REG_REPORT_{ym}.xlsx"
    from openpyxl import load_workbook
    sheets = load_workbook(reg).sheetnames
    checks = [{"check": f"{reg.name} sheets", "ok": sheets == ["RWA", "Delinquency", "LLP_Coverage"],
               "problems": [] if sheets == ["RWA", "Delinquency", "LLP_Coverage"] else [str(sheets)]}]
    money = ("TOTAL_EXPOSURE", "RWA", "TOTAL_BALANCE", "TOTAL_PAST_DUE", "GROSS_LOANS", "TOTAL_ALLOWANCE",
             "NPL_BALANCE", "TOTAL_REVENUE", "NET_PROFIT")
    for s in ["RWA", "Delinquency", "LLP_Coverage"]:
        checks.append(check_sheet(reg, s, EXPORTS / f"REG_REPORT_{ym}_{s}.csv", gx001=s == "LLP_Coverage",
                                  money=money, resort=gx002_order if s == "Delinquency" else None))
    checks.append(check_sheet(out_dir / f"PROFITABILITY_{ym}.xlsx", "By_Segment",
                              REFERENCE / "reports__segment_profitability.csv", money=money))
    ok = True
    for d in diffs + checks:
        good = d["ok"]
        ok &= bool(good)
        print(("PASS " if good else "FAIL ") + json.dumps(d, default=str))
    if args.json:
        Path(args.json).write_text(json.dumps({"stats": stats, "diffs": diffs, "checks": checks}, indent=2,
                                              default=str))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
