# Phase 0 — Independent validation report

I'm the independent Phase 0 test agent. I re-derived every fact below myself: I wrote my own scripts in `/tmp/p0v/` (`verify.py`, `verify_spark.py`, `verify_tera.py`) and did not import `golden_baseline.py`. I reproduced the order-independent checksum two ways, once with the stdlib `csv` module and once with pandas, and the two results match.

* Branch `devin/1796101318-pyspark-phase0`, HEAD `9425844`. The working tree was clean and I changed nothing except this report.
* Golden files: `/data/sas/golden`. Manifest timestamps 2026-12-01 05:08:39–05:08:41Z.
* Re-run: `/tmp/golden_rerun/golden`, from `docker compose -f docker/compose.yml run --rm -v /tmp/golden_rerun:/data/sas sas`. It exited 0 and printed `run-banking: row counts match …`. Manifest timestamps 05:09:58–05:10:00Z.
* Runtime: Spark 3.5.3, delta-spark 3.2.1, Python 3.12.16, OpenJDK 21.0.13.1, pandas 3.1.2, openpyxl 3.1.5, pyreadstat 1.3.8.

## Pass/fail by criterion

| # | Criterion | Result | Evidence |
|---|---|---|---|
| 1 | Each of the 8 expected tables has a golden CSV (`lib__member.csv`), plus `row_counts.csv`, `controls.csv` and `manifest.json`. All of them can be read by pandas and Spark | PASS | All 8 `lib__member.csv` files exist, as do all 3 auxiliary files. There are 10 CSVs in total, and each was read by `pd.read_csv` and by `spark.read.option('header',True).csv`. Spark's column lists match the CSV header for every file. `manifest.json` parses as JSON. |
| 2 | Row counts from Spark and pandas equal `docker/expected/row_counts.csv`, golden `row_counts.csv` and `manifest.json` | PASS | All 8 tables match on Spark `count()` (string and inferSchema reads), pandas `len`, the stdlib csv count, golden `row_counts.csv` and `manifest.json` `row_counts`. See the table below. |
| 3 | `golden_spec.json` is accurate (columns and order, n_rows, sha256) | PASS | My own recomputation matches the spec for all 10 datasets on columns in order, `n_rows`, `sha256` (both implementations), `null_counts`, pandas `dtypes` and `file`. `spec.manifest` equals the golden `manifest.json`. |
| 4 | The harness is reproducible | PASS (with a documented exception) | The re-run exited 0. 8 of 10 datasets have exactly the spec's sha256. Two do not, and each differs in exactly one column, a run-time timestamp: `curated__risk_scores.SCORE_TIMESTAMP` (2111720921 → 2111721000) and `stg_bank__cust_accounts_daily.LOAD_TIMESTAMP` (2111720919 → 2111720999). These are SAS datetimes for 2026-12-01 05:08:41/05:10:00 and 05:08:39/05:09:59, i.e. the wall clock when each run happened, and the column is constant within each run. With that column left out, both datasets match the original row for row. **The spec should exclude these two columns from the sha256, or normalise them** (details under Discrepancies, D1). |
| 5 | Runtime: Delta, Oracle/Postgres JDBC, the Teradata class, Python libraries | PASS | **Delta**: I wrote 100 rows to `/tmp/p0v/delta_smoke` and read them back: count=100, sum(sq)=328350, `_delta_log` present, `DESCRIBE HISTORY`=[WRITE]. **Oracle** (ojdbc11, `localhost:1521/FREEPDB1`, DW_BANKING): `select 1, user from dual` returned {'ONE': '1.0000000000', 'U': 'DW_BANKING'}. **Postgres** (`localhost:5433/analytics`) returned one=1, user=analytics, PostgreSQL 16.16. **Teradata**: `Class.forName('com.teradata.jdbc.TeraDriver')` succeeded, loaded from `file:/home/ubuntu/work/jars/terajdbc-20.00.00.34.jar`, driver 20.0, `acceptsURL(jdbc:teradata://…)`=true. A Spark `format('jdbc')` read with that driver failed inside the Teradata driver itself (`[TeraJDBC 20.00.00.34] …`), with no `ClassNotFoundException`, so the class does load on the Spark classpath. **Imports**: pandas, openpyxl and pyreadstat all import. |
| 6 | Skeleton | PASS | `migration/{config,lookups,utils,jobs,workflows,tests}/__init__.py` all exist, plus `jobs/{banking,insurance,reports}/__init__.py`. `requirements.txt` pins pyspark==3.5.3 and delta-spark==3.2.1, and lists pandas>=2.2, openpyxl>=3.1 and pyreadstat>=1.2. `bash -n migration/scripts/setup_env.sh` passes (rc 0). |
| 7 | Baseline schemas and null counts recorded | PASS | Spark's inferSchema types and per-column null counts are listed below. Spark and pandas null counts are identical for every column of every dataset. |

Scope (already accepted): only the 8 banking tables have SAS golden outputs. The claim is documented in `docker/README.md` under "Extended run (insurance, profitability, hierarchy) — needs SAS 9.4", which says the extended drivers (`claims_processing`, `policy_valuation`, `customer_profitability`, `Parent-Child-Index`) are not wired into the container and lists the specific OpenSAS v0.6.5 failures for claims, policy valuation and the hierarchy program. It is also restated in `migration/docs/phase0_environment.md`. I did not count the missing golden files for those programs as a failure.

## Row counts

| Table | Golden file | expected | golden row_counts | manifest | pandas | Spark | spec n_rows | cols | spec sha256 (16) | re-run sha256 = spec |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| STG_BANK.CUST_ACCOUNTS_DAILY | `stg_bank__cust_accounts_daily.csv` | 466 | 466 | 466 | 466 | 466 | 466 | 29 | `b32353347dd57364` | NO (timestamp col only) |
| STG_BANK.ACCT_EXCEPTIONS | `stg_bank__acct_exceptions.csv` | 32 | 32 | 32 | 32 | 32 | 32 | 29 | `f2ce03074e2ad924` | yes |
| CURATED.DAILY_TRANSACTIONS | `curated__daily_transactions.csv` | 18903 | 18903 | 18903 | 18903 | 18903 | 18903 | 10 | `5488862aa060ca22` | yes |
| CURATED.TXN_ANOMALIES | `curated__txn_anomalies.csv` | 46 | 46 | 46 | 46 | 46 | 46 | 23 | `fe9cd696fdb17354` | yes |
| CURATED.RISK_SCORES | `curated__risk_scores.csv` | 236 | 236 | 236 | 236 | 236 | 236 | 35 | `f67c2ef9e6af5845` | NO (timestamp col only) |
| REPORTS.MONTHLY_RWA | `reports__monthly_rwa.csv` | 59 | 59 | 59 | 59 | 59 | 59 | 7 | `983d902da06b9afc` | yes |
| REPORTS.DELINQUENCY_AGING | `reports__delinquency_aging.csv` | 70 | 70 | 70 | 70 | 70 | 70 | 7 | `5b8637db81f1319d` | yes |
| REPORTS.LLP_COVERAGE | `reports__llp_coverage.csv` | 6 | 6 | 6 | 6 | 6 | 6 | 8 | `ac7b43d015e73b7f` | yes |
| (aux) | `row_counts.csv` | – | – | – | 8 | 8 | 8 | 2 | `464da7328baca70c` | yes |
| (aux) | `controls.csv` | – | – | – | 5 | 5 | 5 | 2 | `d13d1e854f4bde33` | yes |

## Baseline schemas (regression spec reference)

These are Spark `inferSchema=true` types with header. Each entry reads `column:type`, and `[n]` is the column's null count, shown only when it is not zero. Spark and pandas null counts are identical. Dates are SAS day numbers counted from 1960-01-01 (for example 23406 = 2024-01-31), and timestamps are SAS seconds counted from 1960-01-01. Both are stored as integers, not ISO strings, so later phases need to convert them explicitly.

**stg_bank__cust_accounts_daily** (466 rows, 29 cols): `ACCOUNT_ID`:string, `CUSTOMER_ID`:string, `ACCOUNT_TYPE`:string, `ACCOUNT_STATUS`:string, `OPEN_DATE`:int, `CLOSE_DATE`:string [466], `CURRENT_BALANCE`:double, `AVAILABLE_BALANCE`:double, `CREDIT_LIMIT`:int, `INTEREST_RATE`:double, `BRANCH_ID`:string, `OFFICER_ID`:string, `LAST_ACTIVITY_DATE`:int, `FIRST_NAME`:string, `LAST_NAME`:string, `SSN_HASH`:string, `DATE_OF_BIRTH`:int, `CUSTOMER_SEGMENT`:string, `RISK_RATING`:int [16], `REGION_CODE`:string, `PRIMARY_EMAIL`:string, `PHONE_NUMBER`:string, `ACCT_AGE_MONTHS`:int, `DAYS_INACTIVE`:int, `UTILIZATION_PCT`:double [345], `DORMANCY_FLAG`:string, `HIGH_BALANCE_FLAG`:string, `SNAPSHOT_DATE`:int, `LOAD_TIMESTAMP`:int

**stg_bank__acct_exceptions** (32 rows, 29 cols): `ACCOUNT_ID`:string, `CUSTOMER_ID`:string, `ACCOUNT_TYPE`:string, `ACCOUNT_STATUS`:string, `OPEN_DATE`:int, `CLOSE_DATE`:string [32], `CURRENT_BALANCE`:double, `AVAILABLE_BALANCE`:double, `CREDIT_LIMIT`:int, `INTEREST_RATE`:double, `BRANCH_ID`:string, `OFFICER_ID`:string, `LAST_ACTIVITY_DATE`:int, `FIRST_NAME`:string, `LAST_NAME`:string, `SSN_HASH`:string, `DATE_OF_BIRTH`:int, `CUSTOMER_SEGMENT`:string, `RISK_RATING`:int [17], `REGION_CODE`:string, `PRIMARY_EMAIL`:string, `PHONE_NUMBER`:string, `ACCT_AGE_MONTHS`:int, `DAYS_INACTIVE`:int, `UTILIZATION_PCT`:double [18], `DORMANCY_FLAG`:string, `HIGH_BALANCE_FLAG`:string, `SNAPSHOT_DATE`:string [32], `LOAD_TIMESTAMP`:string [32]

**curated__daily_transactions** (18903 rows, 10 cols): `TRANSACTION_ID`:string, `ACCOUNT_ID`:string, `TRANSACTION_TYPE`:string, `CHANNEL`:string, `MERCHANT_CATEGORY`:int, `DESCRIPTION`:string, `CURRENCY_CODE`:string, `TRANSACTION_DATE`:int, `TRANSACTION_AMOUNT`:double, `POST_DATE`:int

**curated__txn_anomalies** (46 rows, 23 cols): `TRANSACTION_ID`:string, `ACCOUNT_ID`:string, `TRANSACTION_TYPE`:string, `CHANNEL`:string, `MERCHANT_CATEGORY`:int, `DESCRIPTION`:string, `CURRENCY_CODE`:string, `TRANSACTION_DATE`:int, `TRANSACTION_AMOUNT`:double, `POST_DATE`:int, `ACCOUNT_TYPE`:string, `CUSTOMER_ID`:string, `CUSTOMER_SEGMENT`:string, `REGION_CODE`:string, `BRANCH_ID`:string, `PRE_TXN_BALANCE`:double, `POST_TXN_BALANCE`:double, `RISK_RATING`:int, `RUNNING_BALANCE`:double, `AVG_TXN_AMT`:double, `STD_TXN_AMT`:double, `Z_SCORE`:double, `ANOMALY_TYPE`:string

**curated__risk_scores** (236 rows, 35 cols): `ACCOUNT_ID`:string, `CUSTOMER_ID`:string, `ACCOUNT_TYPE`:string, `CURRENT_BALANCE`:double, `CREDIT_LIMIT`:int, `ACCT_AGE_MONTHS`:int, `DAYS_INACTIVE`:int, `UTILIZATION_PCT`:double [115], `CUSTOMER_SEGMENT`:string, `REGION_CODE`:string, `FICO_SCORE`:int, `VANTAGE_SCORE`:int, `BUREAU_INQS_6MO`:int, `BUREAU_TRADES_OPEN`:int, `BUREAU_DEROGS`:int, `BUREAU_UTIL_PCT`:double, `BUREAU_OLDEST_TRADE_MO`:int, `PMT_ONTIME_12MO`:int, `PMT_LATE_30_12MO`:int, `PMT_LATE_60_12MO`:int, `PMT_LATE_90_12MO`:int, `MAX_DAYS_PAST_DUE_EVER`:int, `MONTHS_SINCE_LAST_DPD`:int [164], `AVG_PMT_RATIO_12MO`:double, `COLLATERAL_VALUE`:double [128], `LAST_APPRAISAL_DATE`:int [128], `LTV`:double [128], `PD`:double, `LGD`:double, `EAD`:double, `EXPECTED_LOSS`:double, `NEW_RISK_RATING`:int, `SCORE_DATE`:int, `MODEL_ID`:string, `SCORE_TIMESTAMP`:int

**reports__monthly_rwa** (59 rows, 7 cols): `REPORT_MONTH`:int, `ACCOUNT_TYPE`:string, `CUSTOMER_SEGMENT`:string, `RISK_WEIGHT`:double, `N_ACCOUNTS`:int, `TOTAL_EXPOSURE`:double, `RWA`:double

**reports__delinquency_aging** (70 rows, 7 cols): `REPORT_MONTH`:int, `ACCOUNT_TYPE`:string, `REGION_CODE`:string, `DELINQ_BUCKET`:string, `N_ACCOUNTS`:int, `TOTAL_BALANCE`:double, `TOTAL_PAST_DUE`:double

**reports__llp_coverage** (6 rows, 8 cols): `REPORT_MONTH`:int, `ACCOUNT_TYPE`:string, `N_LOANS`:int, `GROSS_LOANS`:double, `TOTAL_ALLOWANCE`:double, `COVERAGE_PCT`:double, `NPL_BALANCE`:double, `NPL_COVERAGE_PCT`:int

**row_counts** (8 rows, 2 cols): `TABLE_NAME`:string, `N_ROWS`:int

**controls** (5 rows, 2 cols): `CONTROL`:string, `VALUE`:double

## Discrepancies and observations

* **D1 (spec change recommended, not blocking): run-time timestamps make two checksums non-reproducible.** `curated__risk_scores.SCORE_TIMESTAMP` and `stg_bank__cust_accounts_daily.LOAD_TIMESTAMP` hold the run's wall-clock `datetime()`. `golden_spec.json` hashes them, so the sha256 for these 2 datasets changes on every run. No other column in any dataset differs between the two runs. Recommendation: add an `exclude_columns` list to `golden_baseline.py` and the spec, containing `curated__risk_scores: [SCORE_TIMESTAMP]` and `stg_bank__cust_accounts_daily: [LOAD_TIMESTAMP]`, and compute the sha256 without them. Validate these columns separately as "non-null, constant within the table, a SAS datetime". `stg_bank__acct_exceptions.LOAD_TIMESTAMP` is entirely null (32/32), so it is stable today, but it should be excluded too for consistency. `manifest.json` `started_utc`/`finished_utc` also change per run, but they are not part of any dataset hash.
* **O1: manifest provenance.** `manifest.json` gives `estate_commit` = `6b24561`, the parent commit. The image (built 2026-12-01T05:08:38Z) actually contains the HEAD `9425844` tree: it includes `migration/` and the new `docker/shims/sendmail.sas`. The commits in between only add insurance seed data, extended-run drivers, the sendmail shim and `migration/`, and no banking program or banking seed file changed. So the golden data is valid, but it is labelled with a commit that doesn't fully match the image. Recommendation: build with `ESTATE_COMMIT=$(git rev-parse HEAD)`.
* **O2: README inconsistency.** The shim table in `docker/README.md` still describes `%sendmail` as "the estate's own `Data/local/sendmail.sas` no-op (not a container shim)", but this branch adds `docker/shims/sendmail.sas` and the image ships it as `/opt/sas/custom/macros/sendmail.sas`. This is a documentation fix only.
* **O3: all-null columns.** Every row of `stg_bank__acct_exceptions` has `SNAPSHOT_DATE` and `LOAD_TIMESTAMP` null (32/32), and every row of `stg_bank__cust_accounts_daily` has `CLOSE_DATE` null (466/466). Spark therefore infers these as `string`. PySpark outputs must not be compared by inferred type for these columns; the target schema should be pinned explicitly (date/timestamp). The exceptions table's nulls are consistent with the estate defect documented as OVR-001 in `docker/README.md`.
* **O4: RISK_RATING** is numeric (int) in every golden file, as the README describes (`RISKRATE.` format).

SIGN-OFF: YES
