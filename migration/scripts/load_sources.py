"""Land the seed data in the migration's sources, the PySpark counterpart of
Data/load_seed_data.sas + docker/sas/load_insurance_seed.sas:

  ORA_DW.*   -> Oracle (JDBC)          TERA_DW.* -> Teradata stand-in (JDBC)
  RAW_BANK.* / RAW_INS.* / CURATED.DAILY_TRANSACTIONS (history) -> Delta

Then reads every table back through config.sources.read_table and prints a
reachability report (JSON) with row counts.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from migration.config.schemas import SOURCE_SCHEMAS  # noqa: E402
from migration.config.settings import REPO_ROOT, load_settings  # noqa: E402
from migration.config.sources import read_sas_csv, read_table, write_table  # noqa: E402
from migration.config.spark import get_spark  # noqa: E402

CSV_DIRS = {"ORA_DW": "oracle_dw", "TERA_DW": "teradata_dw", "RAW_BANK": "raw_bank",
            "RAW_INS": "raw_ins", "CURATED": "curated"}


def seed_tables(business_date: str) -> list[str]:
    ymd = business_date
    return sorted(SOURCE_SCHEMAS) + [f"RAW_BANK.TXN_FEED_{ymd}", f"RAW_INS.CLAIMS_FEED_{ymd}",
                                     "CURATED.DAILY_TRANSACTIONS"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv-root", default=str(REPO_ROOT / "Data" / "csv"))
    ap.add_argument("--only", default="", help="comma-separated librefs to load (default all)")
    ap.add_argument("--check-only", action="store_true", help="skip loading, just check reachability")
    args = ap.parse_args()

    settings = load_settings()
    spark = get_spark(settings, "load-sources")
    only = {x.strip().upper() for x in args.only.split(",") if x.strip()}
    report = []
    for table in seed_tables(settings.business_date.strftime("%Y%m%d")):
        lib, member = table.split(".")
        if only and lib not in only:
            continue
        path = Path(args.csv_root) / CSV_DIRS[lib] / f"{member}.csv"
        entry = {"table": table, "kind": "jdbc" if settings.library(lib).jdbc else "delta",
                 "location": settings.table_location(lib, member)}
        try:
            if not args.check_only:
                df = read_sas_csv(spark, path, table)
                entry["csv_rows"] = df.count()
                write_table(df, settings, table, allow_read_only=True)
            entry["rows"] = read_table(spark, settings, table).count()
            entry["reachable"] = True
        except Exception as exc:  # noqa: BLE001
            entry["reachable"] = False
            entry["error"] = str(exc).splitlines()[0][:300]
        report.append(entry)
        print(json.dumps(entry), flush=True)
    bad = [e for e in report if not e["reachable"] or e.get("csv_rows", e.get("rows")) != e.get("rows")]
    print(f"load_sources: {len(report) - len(bad)}/{len(report)} tables reachable with matching counts")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
