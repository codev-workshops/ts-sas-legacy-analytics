"""Task graphs for the batch workflows (BatchJobs/*.sas step lists).

Each task calls one migrated job with settings whose business_date is the run date
(the SAS orchestrators set &CURR_DT = &run_date before each %include)."""
from __future__ import annotations

from migration.workflows.runner import Task, Workflow


def _load_customer_accounts(spark, s):
    from migration.jobs.banking import load_customer_accounts
    return load_customer_accounts.run(spark, s)


def _daily_transaction_processing(spark, s):
    from migration.jobs.banking import daily_transaction_processing
    return daily_transaction_processing.run(spark, s)


def _credit_risk_scoring(spark, s):
    from migration.jobs.banking import credit_risk_scoring
    return credit_risk_scoring.run(spark, s)


def _monthly_regulatory_reporting(spark, s):
    """monthly_regulatory_reporting.sas Steps 1-3 (tables) and Step 4 (REG_REPORT workbook)."""
    from migration.jobs.banking import monthly_regulatory_reporting
    from migration.jobs.reports import regulatory_report_export
    return {"tables": monthly_regulatory_reporting.run(spark, s),
            "export": regulatory_report_export.run(spark, s)}


def _claims_processing(spark, s):
    from migration.jobs.insurance import claims_processing
    return claims_processing.run(spark, s)


def _policy_valuation(spark, s):
    from migration.jobs.insurance import policy_valuation
    return policy_valuation.run(spark, s)


def _customer_profitability(spark, s):
    from migration.jobs.reports import customer_profitability
    return customer_profitability.run(spark, s)


def _parent_child_index(spark, s):
    from migration.jobs.hierarchy import parent_child_index
    out = parent_child_index.run(spark, s, write=True)
    return {"max_hier_v1": out["max_hier_v1"], "max_hier_v2": out["max_hier_v2"]}


P = "/opt/sas/custom/programs"
PCI_OUTPUTS = tuple(f"CURATED.PCI_{k}" for k in (
    "OPTION1_V1", "OPTION2_V1", "DIM_ACCT_V1", "SUM1_V1", "SUM2_V1", "OPTION1_V2", "OPTION2_V2", "DIM_ACCT_V2",
    "SUM1_V2", "SUM2_V2", "SUM3", "DIM_ACCT2", "DIM_ACCT_NAMES", "V_DIM_ACCT", "FACT_STORES"))

DAILY_BANKING = Workflow("daily_banking", "BANK", (
    Task(1, "load_customer_accounts", "Load Customer Accounts", f"{P}/Banking/load_customer_accounts.sas",
         _load_customer_accounts, outputs=("STG_BANK.CUST_ACCOUNTS_DAILY", "STG_BANK.ACCT_EXCEPTIONS")),
    Task(2, "daily_transaction_processing", "Daily Transaction Processing",
         f"{P}/Banking/daily_transaction_processing.sas", _daily_transaction_processing, outputs=("CURATED.DAILY_TRANSACTIONS", "CURATED.TXN_ANOMALIES", "CURATED.RUNNING_BALANCES")),
    Task(3, "credit_risk_scoring", "Credit Risk Scoring", f"{P}/Banking/credit_risk_scoring.sas",
         _credit_risk_scoring, outputs=("CURATED.RISK_SCORES", "CURATED.RISK_MIGRATION", "REPORTS.RISK_SUMMARY")),
    Task(4, "monthly_regulatory_reporting", "Monthly Regulatory Reporting",
         f"{P}/Banking/monthly_regulatory_reporting.sas", _monthly_regulatory_reporting, outputs=("REPORTS.MONTHLY_RWA", "REPORTS.DELINQUENCY_AGING", "REPORTS.LLP_COVERAGE", "REPORTS.CAPITAL_ADEQUACY")),
), summary_alert=True, schedule="0 45 5 * * ?")                     # Control-M BANK_MASTER 05:45

DAILY_INSURANCE = Workflow("daily_insurance", "INS", (
    Task(1, "claims_processing", "Claims Processing", f"{P}/Insurance/claims_processing.sas", _claims_processing, outputs=("STG_INS.CLAIMS_REGISTER", "STG_INS.CLAIMS_REVIEW_QUEUE", "STG_INS.FRAUD_ALERTS")),
    Task(2, "policy_valuation", "Policy Valuation", f"{P}/Insurance/policy_valuation.sas", _policy_valuation, outputs=("STG_INS.POLICY_VALUATION", "REPORTS.LOSS_RATIO_SUMMARY")),
), schedule="0 0 7 * * ?")                                          # Control-M INS_MASTER 07:00

# Not in BatchJobs/: the estate runs these ad hoc. Scheduled monthly, after the banking batch.
MONTHLY_REPORTS = Workflow("monthly_reports", "RPT", (
    Task(1, "customer_profitability", "Customer Profitability", f"{P}/Reports/customer_profitability.sas",
         _customer_profitability, outputs=("REPORTS.CUSTOMER_PNL", "REPORTS.SEGMENT_PROFITABILITY", "REPORTS.BRANCH_PROFITABILITY")),
    Task(2, "parent_child_index", "Parent-Child Index", f"{P}/Parent-Child-Index.sas", _parent_child_index, outputs=PCI_OUTPUTS),
), schedule="0 0 9 2 * ?")

WORKFLOWS = {w.name: w for w in (DAILY_BANKING, DAILY_INSURANCE, MONTHLY_REPORTS)}
