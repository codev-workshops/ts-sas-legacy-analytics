"""Step 4 of Programs/Banking/monthly_regulatory_reporting.sas: REG_REPORT_yyyymm.xlsx.

The estate calls %export_xlsx(data=, file=, sheet=) three times with one FILE=, but the
production macro only declares DATA/PATH/REPLACE/LABEL, so SAS 9.4 rejects the calls
(EX-002, migration_decisions.md). The port implements the evident intent: one workbook,
sheets RWA / Delinquency / LLP_Coverage, rows in the SAS ORDER BY order.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from migration.config.sources import read_table
from migration.jobs.banking.monthly_regulatory_reporting import BUCKETS
from migration.utils.export import export_xlsx
from migration.utils.macros import parmv



def _bucket():
    return F.coalesce(*[F.when(F.col("DELINQ_BUCKET") == b, i) for i, b in enumerate(BUCKETS)], F.lit(len(BUCKETS)))


# RWA: SAS orders by ACCOUNT_TYPE, CUSTOMER_SEGMENT only; MTG rows repeat per RISK_WEIGHT (a GROUP BY
# key) and SAS keeps them in GROUP BY order, i.e. ascending RISK_WEIGHT.
SHEETS = [
    ("REPORTS.MONTHLY_RWA", "RWA", ["ACCOUNT_TYPE", "CUSTOMER_SEGMENT", "RISK_WEIGHT"]),
    ("REPORTS.DELINQUENCY_AGING", "Delinquency", ["ACCOUNT_TYPE", "REGION_CODE", _bucket]),
    ("REPORTS.LLP_COVERAGE", "LLP_Coverage", ["ACCOUNT_TYPE"]),
]
FORMATS = {**{c: "dollar20.2" for c in ["TOTAL_EXPOSURE", "RWA", "TOTAL_BALANCE", "TOTAL_PAST_DUE", "GROSS_LOANS",
                                         "TOTAL_ALLOWANCE", "NPL_BALANCE"]},
           "COVERAGE_PCT": "8.2", "NPL_COVERAGE_PCT": "8.2"}


def run(spark: SparkSession, settings, report_month: str | None = None, out_dir: Path | None = None) -> dict:
    report_month = parmv("report_month", report_month or settings.prev_ym, req=True)
    path = Path(out_dir or settings.report_path) / f"REG_REPORT_{report_month}.xlsx"
    rows = {sheet: export_xlsx(read_table(spark, settings, t).orderBy(*[o() if callable(o) else o for o in order]), path, sheet=sheet, formats=FORMATS)
            for t, sheet, order in SHEETS}
    return {"xlsx": str(path), **rows}
