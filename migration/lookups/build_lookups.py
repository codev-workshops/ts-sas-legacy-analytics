"""Publish the PROC FORMAT catalogs as Delta lookup tables.

  BANKING.FORMATS    <- Formats/banking_formats.sas
  INSURANCE.FORMATS  <- Formats/insurance_formats.sas

Rows are CNTLOUT-shaped (see parse_formats.py). sas_formats.csv is the
committed seed; it is regenerated from the SAS source so drift fails tests.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from migration.config.settings import REPO_ROOT, load_settings  # noqa: E402
from migration.config.sources import read_table, write_table  # noqa: E402
from migration.config.spark import get_spark  # noqa: E402
from migration.lookups.parse_formats import FIELDS, parse  # noqa: E402

SOURCES = {"BANKING": REPO_ROOT / "Formats" / "banking_formats.sas",
           "INSURANCE": REPO_ROOT / "Formats" / "insurance_formats.sas"}


def main() -> None:
    settings = load_settings()
    spark = get_spark(settings, "build-lookups")
    for lib, src in SOURCES.items():
        rows = parse(src)
        df = spark.createDataFrame([[r[f] for f in FIELDS] for r in rows],
                                   ", ".join(f"{f} string" for f in FIELDS))
        write_table(df, settings, f"{lib}.FORMATS")
        n = read_table(spark, settings, f"{lib}.FORMATS").count()
        print(f"{lib}.FORMATS: {n} rows, {len({r['FMTNAME'] for r in rows})} formats "
              f"-> {settings.table_location(lib, 'FORMATS')}")


if __name__ == "__main__":
    main()
