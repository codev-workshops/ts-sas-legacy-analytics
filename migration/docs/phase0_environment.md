# Phase 0 — Environment & baseline

## Runtime (verified on the shared VM)

| Component | Version |
|---|---|
| Python | 3.12 (venv `~/venvs/pyspark`) |
| Java | OpenJDK 21 |
| PySpark | 3.5.3 |
| delta-spark | 3.2.1 (Delta write/read smoke test OK) |
| pandas / openpyxl / pyreadstat | 3.x / 3.1.5 / 1.3.8 |
| JDBC | ojdbc11 23.5, terajdbc 20.00.00.34, postgresql 42.7.4 |
| ORA_DW stand-in | `gvenzl/oracle-free:23-slim-faststart` (healthy) |
| TERA_DW stand-in | `postgres:16` |

## Golden outputs

Docker harness (`run-banking`, OpenSAS v0.6.5) regenerated `/data/sas/golden`.
Row counts match `docker/expected/row_counts.csv`. Spec: `tests/golden_spec/golden_baseline.md`.

| Dataset | Rows | Source |
|---|---:|---|
| STG_BANK.CUST_ACCOUNTS_DAILY | 466 | SAS (OpenSAS) |
| STG_BANK.ACCT_EXCEPTIONS | 32 | SAS (OpenSAS) |
| CURATED.DAILY_TRANSACTIONS | 18903 | SAS (OpenSAS) |
| CURATED.TXN_ANOMALIES | 46 | SAS (OpenSAS) |
| CURATED.RISK_SCORES | 236 | SAS (OpenSAS) |
| REPORTS.MONTHLY_RWA | 59 | SAS (OpenSAS) |
| REPORTS.DELINQUENCY_AGING | 70 | SAS (OpenSAS) |
| REPORTS.LLP_COVERAGE | 6 | SAS (OpenSAS) |

Insurance, `customer_profitability` and `Parent-Child-Index` have no SAS golden
outputs: OpenSAS cannot run them reliably (see `docker/README.md`, "Extended run").
Phase 3 compares them against reference outputs, labelled as such.
