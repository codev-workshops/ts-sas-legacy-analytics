"""Phase 3 harness: seed a fresh lakehouse, run the migrated jobs in SAS batch
order for the business date, and diff every output against /data/sas/golden.

    LAKEHOUSE_ROOT=/tmp/p3lh python -m migration.scripts.run_phase3 [--no-seed] [--json out.json]
"""
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path

from migration.config.settings import load_settings
from migration.config.sources import read_table
from migration.config.spark import get_spark
from migration.scripts.compare_golden import compare

FIXED_TS = datetime(2026, 1, 1)
# golden table -> (target, keys, presence_only)
BANKING = {
    "stg_bank__cust_accounts_daily": ("STG_BANK.CUST_ACCOUNTS_DAILY", ["ACCOUNT_ID"], ("LOAD_TIMESTAMP",)),
    "stg_bank__acct_exceptions": ("STG_BANK.ACCT_EXCEPTIONS", None, ("LOAD_TIMESTAMP",)),
    "curated__daily_transactions": ("CURATED.DAILY_TRANSACTIONS", ["TRANSACTION_ID"], ()),
    "curated__txn_anomalies": ("CURATED.TXN_ANOMALIES", ["TRANSACTION_ID"], ()),
    "curated__risk_scores": ("CURATED.RISK_SCORES", None, ("SCORE_TIMESTAMP",)),
    "reports__monthly_rwa": ("REPORTS.MONTHLY_RWA", ["ACCOUNT_TYPE", "CUSTOMER_SEGMENT", "RISK_WEIGHT"], ()),
    "reports__delinquency_aging": ("REPORTS.DELINQUENCY_AGING", ["ACCOUNT_TYPE", "REGION_CODE", "DELINQ_BUCKET"], ()),
    "reports__llp_coverage": ("REPORTS.LLP_COVERAGE", ["ACCOUNT_TYPE"], ()),
}


REFERENCE = Path("/data/sas/golden/reference")
# independent-reference table -> (target, keys)
INSURANCE = {
    "stg_ins__claims_register": ("STG_INS.CLAIMS_REGISTER", ["CLAIM_ID", "FRAUD_SCORE"]),
    "stg_ins__claims_review_queue": ("STG_INS.CLAIMS_REVIEW_QUEUE", ["CLAIM_ID", "FRAUD_SCORE"]),
    "stg_ins__fraud_alerts": ("STG_INS.FRAUD_ALERTS", ["CLAIM_ID", "FRAUD_SCORE"]),
    "stg_ins__policy_valuation": ("STG_INS.POLICY_VALUATION", ["POLICY_ID"]),
    "reports__loss_ratio_summary": ("REPORTS.LOSS_RATIO_SUMMARY", ["POLICY_TYPE"]),
}
PCI = {"option1_v1": None, "option2_v1": None, "dim_acct_v1": None, "sum1_v1": None, "sum2_v1": None,
       "option1_v2": None, "option2_v2": None, "dim_acct_v2": None, "sum1_v2": None, "sum2_v2": None,
       "dim_acct_names": None, "dim_acct2": None, "v_dim_acct": None, "fact_stores": None, "sum3": None}


def gx001_llp(spark, settings):
    """GX-001: OpenSAS evaluates `calculated NPL_BALANCE` inside the CASE as 0
    (docker/sas/probe_calculated_aggregate.sas), so golden NPL_COVERAGE_PCT is 0.
    Compare every other column to golden, and NPL_COVERAGE_PCT to the SAS 9.4
    definition recomputed from golden's own TOTAL_ALLOWANCE / NPL_BALANCE."""
    import pandas as pd
    df = read_table(spark, settings, "REPORTS.LLP_COVERAGE")
    d = compare(df, "reports__llp_coverage.csv", table="REPORTS.LLP_COVERAGE", keys=["ACCOUNT_TYPE"],
                ignore=("NPL_COVERAGE_PCT",))
    g = pd.read_csv("/data/sas/golden/reports__llp_coverage.csv")
    exp = {r.ACCOUNT_TYPE: (r.TOTAL_ALLOWANCE / r.NPL_BALANCE * 100 if r.NPL_BALANCE > 0 else 0.0)
           for r in g.itertuples()}
    for r in df.collect():
        if abs(r["NPL_COVERAGE_PCT"] - exp[r["ACCOUNT_TYPE"]]) > 1e-6 * max(1.0, abs(exp[r["ACCOUNT_TYPE"]])):
            d.mismatches["NPL_COVERAGE_PCT"] = d.mismatches.get("NPL_COVERAGE_PCT", 0) + 1
    d.golden += " (+GX-001)"
    return d


def seed(settings, only: str = "RAW_BANK,CURATED,STG_BANK,RAW_INS") -> None:
    if settings.lakehouse.exists() and str(settings.lakehouse).startswith(("/tmp/", str(Path.home()))):
        shutil.rmtree(settings.lakehouse)
    subprocess.run([sys.executable, "-m", "migration.scripts.load_sources", "--only", only], check=True)


def run_banking(spark, settings) -> dict:
    from migration.jobs.banking import (credit_risk_scoring, daily_transaction_processing,
                                        load_customer_accounts, monthly_regulatory_reporting)
    return {
        "load_customer_accounts": load_customer_accounts.run(spark, settings, load_ts=FIXED_TS),
        "daily_transaction_processing": daily_transaction_processing.run(spark, settings),
        "credit_risk_scoring": credit_risk_scoring.run(spark, settings, score_ts=FIXED_TS),
        "monthly_regulatory_reporting": monthly_regulatory_reporting.run(spark, settings),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-seed", action="store_true")
    ap.add_argument("--json")
    args = ap.parse_args()
    settings = load_settings()
    if not args.no_seed:
        seed(settings)
    spark = get_spark(settings)
    stats = run_banking(spark, settings)
    diffs = [gx001_llp(spark, settings) if g == "reports__llp_coverage" else
             compare(read_table(spark, settings, t), f"{g}.csv", table=t, keys=k, presence_only=p)
             for g, (t, k, p) in BANKING.items()]
    from migration.jobs.hierarchy import parent_child_index
    from migration.jobs.insurance import claims_processing, policy_valuation
    stats["claims_processing"] = claims_processing.run(spark, settings)
    stats["policy_valuation"] = policy_valuation.run(spark, settings)
    diffs += [compare(read_table(spark, settings, t), REFERENCE / f"{g}.csv", table=t, keys=k)
              for g, (t, k) in INSURANCE.items()]
    pci = parent_child_index.run(spark, settings, write=True)
    stats["parent_child_index"] = {"max_hier_v1": pci["max_hier_v1"], "max_hier_v2": pci["max_hier_v2"]}
    diffs += [compare(pci[k], REFERENCE / f"pci__{k}.csv", table=f"PCI.{k}") for k in PCI]
    for d in diffs:
        print(("PASS " if d.ok else "FAIL ") + d.to_json())
    if args.json:
        Path(args.json).write_text(json.dumps({"stats": stats, "diffs": [json.loads(d.to_json()) for d in diffs]},
                                              indent=2, default=str))
    return 0 if all(d.ok for d in diffs) else 1


if __name__ == "__main__":
    raise SystemExit(main())
