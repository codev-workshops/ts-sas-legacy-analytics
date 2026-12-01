"""Typed schemas for the source tables, taken from the INPUT/INFORMAT
statements in Data/load_seed_data.sas and docker/sas/load_insurance_seed.sas.

Types: "C" = character, "N" = SAS numeric (double), "D" = SAS date (DATE9. in CSV).
"""
from __future__ import annotations

from pyspark.sql import types as T

SOURCE_SCHEMAS: dict[str, list[tuple[str, str]]] = {
    "ORA_DW.CUST_DEMOGRAPHICS": [
        ("CUSTOMER_ID", "C"), ("FIRST_NAME", "C"), ("LAST_NAME", "C"), ("SSN_HASH", "C"),
        ("DATE_OF_BIRTH", "D"), ("CUSTOMER_SEGMENT", "C"), ("RISK_RATING", "N"),
        ("REGION_CODE", "C"), ("PRIMARY_EMAIL", "C"), ("PHONE_NUMBER", "C")],
    "ORA_DW.CUST_ACCOUNTS": [
        ("ACCOUNT_ID", "C"), ("CUSTOMER_ID", "C"), ("ACCOUNT_TYPE", "C"), ("ACCOUNT_STATUS", "C"),
        ("OPEN_DATE", "D"), ("CLOSE_DATE", "D"), ("CURRENT_BALANCE", "N"),
        ("AVAILABLE_BALANCE", "N"), ("CREDIT_LIMIT", "N"), ("INTEREST_RATE", "N"),
        ("BRANCH_ID", "C"), ("OFFICER_ID", "C"), ("LAST_ACTIVITY_DATE", "D")],
    "ORA_DW.BUREAU_SCORES": [
        ("CUSTOMER_ID", "C"), ("SCORE_DATE", "D"), ("FICO_SCORE", "N"), ("VANTAGE_SCORE", "N"),
        ("BUREAU_INQS_6MO", "N"), ("BUREAU_TRADES_OPEN", "N"), ("BUREAU_DEROGS", "N"),
        ("BUREAU_UTIL_PCT", "N"), ("BUREAU_OLDEST_TRADE_MO", "N")],
    "ORA_DW.PAYMENT_HISTORY": [
        ("ACCOUNT_ID", "C"), ("PMT_ONTIME_12MO", "N"), ("PMT_LATE_30_12MO", "N"),
        ("PMT_LATE_60_12MO", "N"), ("PMT_LATE_90_12MO", "N"), ("MAX_DAYS_PAST_DUE_EVER", "N"),
        ("MONTHS_SINCE_LAST_DPD", "N"), ("AVG_PMT_RATIO_12MO", "N")],
    "ORA_DW.COLLATERAL": [
        ("ACCOUNT_ID", "C"), ("COLLATERAL_VALUE", "N"), ("LAST_APPRAISAL_DATE", "D")],
    "ORA_DW.LOAN_DETAILS": [
        ("ACCOUNT_ID", "C"), ("LOAN_PURPOSE", "C"), ("ORIG_AMOUNT", "N"), ("ORIG_DATE", "D"),
        ("TERM_MONTHS", "N"), ("LTV", "N"), ("DAYS_PAST_DUE", "N"), ("PAST_DUE_AMOUNT", "N"),
        ("ALLOWANCE_AMT", "N")],
    "TERA_DW.FRAUD_INDICATORS": [
        ("POLICY_ID", "C"), ("CLAIMANT_ID", "C"), ("FRAUD_SCORE", "N"), ("INDICATOR_FLAGS", "C"),
        ("SCORE_DATE", "D")],
    "RAW_BANK.DAILY_RATES": [("RATE_DATE", "D"), ("RATE_TYPE", "C"), ("RATE_VALUE", "N")],
    "RAW_INS.POLICIES": [
        ("POLICY_ID", "C"), ("CUSTOMER_ID", "C"), ("POLICY_TYPE", "C"), ("STATUS", "C"),
        ("EFFECTIVE_DATE", "D"), ("EXPIRATION_DATE", "D"), ("ANNUAL_PREMIUM", "N"),
        ("SUM_INSURED", "N"), ("DEDUCTIBLE", "N"), ("RISK_CATEGORY", "C"),
        ("UNDERWRITING_CLASS", "C"), ("AGENT_ID", "C"), ("BRANCH_CODE", "C")],
    "RAW_INS.CLAIMS": [
        ("CLAIM_ID", "C"), ("POLICY_ID", "C"), ("LOSS_DATE", "D"), ("INCURRED_AMOUNT", "N"),
        ("PAID_AMOUNT", "N"), ("RESERVED_AMOUNT", "N"), ("CLAIM_STATUS", "C")],
    "RAW_INS.PREMIUMS": [
        ("POLICY_ID", "C"), ("PAYMENT_DATE", "D"), ("PREMIUM_AMOUNT", "N"), ("PAYMENT_STATUS", "C")],
}

TXN_SCHEMA = [
    ("TRANSACTION_ID", "C"), ("ACCOUNT_ID", "C"), ("TRANSACTION_DATE", "D"),
    ("TRANSACTION_TYPE", "C"), ("TRANSACTION_AMOUNT", "N"), ("CHANNEL", "C"),
    ("MERCHANT_CATEGORY", "C"), ("DESCRIPTION", "C"), ("POST_DATE", "D"), ("CURRENCY_CODE", "C")]
CLAIMS_FEED_SCHEMA = [
    ("CLAIM_ID", "C"), ("POLICY_ID", "C"), ("CLAIMANT_ID", "C"), ("LOSS_DATE", "D"),
    ("REPORT_DATE", "D"), ("CLAIMED_AMOUNT", "N"), ("COVERAGE_CODE", "C"), ("LOSS_CAUSE", "C")]

_SPARK = {"C": T.StringType(), "N": T.DoubleType(), "D": T.DateType()}


def schema_for(table: str) -> list[tuple[str, str]]:
    """SAS-typed column list for LIB.MEMBER (daily feeds match by prefix)."""
    t = table.upper()
    if t in SOURCE_SCHEMAS:
        return SOURCE_SCHEMAS[t]
    if t.startswith("RAW_BANK.TXN_FEED_") or t == "CURATED.DAILY_TRANSACTIONS":
        return TXN_SCHEMA
    if t.startswith("RAW_INS.CLAIMS_FEED_"):
        return CLAIMS_FEED_SCHEMA
    raise KeyError(f"no source schema for {table}")


def spark_schema(table: str) -> T.StructType:
    return T.StructType([T.StructField(c, _SPARK[k], True) for c, k in schema_for(table)])
