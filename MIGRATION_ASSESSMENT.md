# SAS migration assessment

## 1. Executive summary

This representative SAS 9.4 estate runs banking analytics (daily account snapshots, transaction ETL and anomaly detection, Basel III credit scoring and regulatory reporting), insurance analytics (claims intake, fraud routing, policy valuation and reserves), and monthly customer profitability reporting. Control-M schedules jobs; SAS/ACCESS, local SAS datasets, format catalogs, and an autocall utility library supply the runtime.

| Inventory | Count and scope |
| --- | --- |
| Pipeline programs | **7**: four banking, two insurance, one profitability report |
| Orchestration and example programs | **2** batch drivers and **1** standalone hierarchy example; **10** files across `Programs/` and `BatchJobs/`, **2,131** physical lines |
| Tracked SAS source files | **116**: 8 programs, 2 batch drivers, 2 autoexecs, 2 format sources, 92 macro-library files, 3 seed/local files, 7 Docker driver/shim files |
| Macro library | **92** reusable utility source files (the README's count); **127** uncommented `%MACRO` definitions across **124** names within those files, including helper/demo definitions. Across all checked-in SAS sources: **146** definitions, **136** unique names (including shim and driver definitions). These are source counts, not a count of production invocations. |
| Formats | **2** catalog build scripts; **14** custom `VALUE` mappings (9 banking, 5 insurance); no custom `INVALUE` or `PICTURE` declarations |

**Readiness: ready for a phased migration, not for production cutover.** The account snapshot is a good first parity target. The Docker fixture and expected results give four banking programs a reproducible starting point, but not full coverage of their outputs, their production integrations, insurance, or profitability. Pin dated data contracts and operational semantics before moving consumers, and require model-risk and regulatory sign-off before retiring SAS. The AMO spreadsheets/packages, Enterprise Guide projects, presentation assets, and sample logs are separate inventory items: none is referenced by these SAS drivers. Confirm their ownership and downstream use before decommissioning; their embedded workflows are not established by the SAS source graph.

## 2. Module inventory

Inputs/outputs in this table are **header declarations**, not inferred contracts. Where the header has no declarations, observed interfaces are explicitly identified. Schedules are the header's Control-M references; actual Control-M job definitions are not in the repository. Line counts include comments and blank lines (`wc -l`).

| File | Purpose | Declared inputs | Declared outputs | Schedule | Lines |
| --- | --- | --- | --- | --- | ---: |
| `Programs/Banking/load_customer_accounts.sas` | Extract Oracle account data, apply business rules and derive metrics for the daily staging snapshot. | `ORA_DW.CUST_ACCOUNTS`, `ORA_DW.CUST_DEMOGRAPHICS`, `RAW_BANK.DAILY_RATES` | `STG_BANK.CUST_ACCOUNTS_DAILY`, `STG_BANK.ACCT_EXCEPTIONS` | Daily 06:00, `BANK_DAILY_01` | 216 |
| `Programs/Banking/daily_transaction_processing.sas` | Validate, enrich and categorize incoming daily transactions; compute running balances and detect anomalies. | `RAW_BANK.TXN_FEED_YYYYMMDD`, `STG_BANK.CUST_ACCOUNTS_DAILY`, `BANKING.FORMATS`; header also names `BANK_DAILY_01` as prerequisite | `CURATED.DAILY_TRANSACTIONS`, `CURATED.TXN_ANOMALIES`, `CURATED.RUNNING_BALANCES` | Daily 07:30, `BANK_DAILY_02` | 246 |
| `Programs/Banking/credit_risk_scoring.sas` | Apply approved scorecard `CRM-2023-Q4-v2`, produce PD/LGD/EAD and update risk ratings via score/migration outputs. | `STG_BANK.CUST_ACCOUNTS_DAILY`, `ORA_DW.BUREAU_SCORES`, `ORA_DW.PAYMENT_HISTORY`, `ORA_DW.COLLATERAL` | `CURATED.RISK_SCORES`, `CURATED.RISK_MIGRATION`, `REPORTS.RISK_SUMMARY` | Weekly Sunday 02:00, `BANK_WEEKLY_01` | 270 |
| `Programs/Banking/monthly_regulatory_reporting.sas` | Produce RWA, capital adequacy, loss provision, LCR inputs, and delinquency/charge-off aggregations as described in the header. | `CURATED.DAILY_TRANSACTIONS`, `STG_BANK.CUST_ACCOUNTS_DAILY`, `ORA_DW.LOAN_DETAILS`, `ORA_DW.COLLATERAL` | `REPORTS.MONTHLY_RWA`, `REPORTS.CAPITAL_ADEQUACY`, `REPORTS.DELINQUENCY_AGING`, `REPORTS.LLP_COVERAGE`, `/data/sas/reports/output/REG_REPORT_YYYYMM.xlsx` | Monthly 3rd business day, `BANK_MONTHLY_01` | 199 |
| `Programs/Insurance/claims_processing.sas` | Intake and validate new claims against policies, screen for fraud, auto-adjudicate or route for manual review, and update the register. | `RAW_INS.CLAIMS_FEED_YYYYMMDD`, `RAW_INS.POLICIES`, `TERA_DW.FRAUD_INDICATORS` | `STG_INS.CLAIMS_REGISTER`, `STG_INS.CLAIMS_REVIEW_QUEUE`, `STG_INS.FRAUD_ALERTS` | Daily 08:00, `INS_DAILY_01` | 238 |
| `Programs/Insurance/policy_valuation.sas` | Calculate in-force policy metrics, premium adequacy, loss ratios and reserve estimates. | `RAW_INS.POLICIES`, `RAW_INS.CLAIMS`, `RAW_INS.PREMIUMS`, `TERA_DW.ACTUARIAL_TABLES` | `STG_INS.POLICY_VALUATION`, `REPORTS.LOSS_RATIO_SUMMARY`, `REPORTS.RESERVE_ADEQUACY` | Monthly 5th business day, `INS_MONTHLY_01` | 206 |
| `Programs/Reports/customer_profitability.sas` | Calculate customer P&L and segment/branch profitability from interest, fees, funding/operating cost and credit losses, as described in the header. | `STG_BANK.CUST_ACCOUNTS_DAILY`, `CURATED.DAILY_TRANSACTIONS`, `CURATED.RISK_SCORES`, `ORA_DW.COST_OF_FUNDS` | `REPORTS.CUSTOMER_PNL`, `REPORTS.SEGMENT_PROFITABILITY`, `REPORTS.BRANCH_PROFITABILITY` | Monthly 10th business day, `BANK_MONTHLY_03` | 176 |
| `BatchJobs/run_daily_banking.sas` | Master daily banking control, ordered execution, status tracking, failure handling and notifications. | None declared; code includes the production autoexec and four banking programs; accepts `run_date` and `restart_from` | None declared; code writes `WORK.BATCH_CONTROL`, appends `ARCHIVE.BATCH_HISTORY` and attempts summary/failure email | Daily 05:45, `BANK_MASTER` | 161 |
| `BatchJobs/run_daily_insurance.sas` | Master daily insurance ETL control. | None declared; code includes the production autoexec and two insurance programs; accepts `run_date` and `restart_from` | None declared; code writes `WORK.BATCH_CONTROL`, appends `ARCHIVE.BATCH_HISTORY` and attempts failure email | Daily 07:00, `INS_MASTER` | 133 |
| `Programs/Parent-Child-Index.sas` | No standard header; inline comments describe a standalone parent-child hierarchy, indexed lookup, dimensional-model and rollup example. | None declared; inline `DATALINES` and autocall helpers `%seplist`, `%hash_define`, `%hash_lookup` | None declared; default-library dimensions, fact table, views and rollups (normally `WORK`) | None in source; no driver reference | 286 |

## 3. Dependency analysis

### Data lineage and orchestration

The graph reconciles header Inputs/Outputs against executable `libref.table` references (including macro-expanded feed names, SQL joins, DATA step outputs, APPEND targets and export calls). Solid arrows show data or configuration, labeled dashed arrows show driver execution or utility calls. The dotted **header only** edges are not production data dependencies in the checked-in code. Terminal outputs are grouped for readability; the table below resolves each module's intermediate stages and persistence.

```mermaid
flowchart LR
    prod["Config/autoexec.sas"]
    local["Config/autoexec_local.sas"]
    ora["ORA_DW: FINPROD / DW_BANKING or local BASE"]
    tera["TERA_DW: ANALYTICS or local BASE"]
    base["BASE libraries, macro defaults, SASAUTOS and FMTSEARCH"]
    source["Data/csv banking fixtures via Data/load_seed_data.sas"]
    lrun["Data/run_local_banking.sas or docker/sas/run_banking.sas"]
    bfmt["BANKING.FORMATS"]
    ifmt["INSURANCE.FORMATS"]
    mac["Macro utilities / local overrides and Docker shims"]
    odbc["Macro/libname_sqlsvr.sas"]
    server["SQL Server via ODBC"]
    bjob["BANK_MASTER"]
    ijob["INS_MASTER"]
    ex["Parent-Child-Index example"]
    hist["ARCHIVE.BATCH_HISTORY"]

    prod --> ora
    prod --> tera
    prod --> base
    local --> ora
    local --> tera
    local --> base
    prod -. "%INCLUDE" .-> bjob
    prod -. "%INCLUDE" .-> ijob
    local --> lrun
    lrun -. "build" .-> bfmt
    lrun -. "seed" .-> source
    source --> ora
    base --> mac
    base --> bfmt
    base --> ifmt
    odbc -. "optional, no pipeline caller" .-> server
    mac -. "autocall" .-> odbc
    mac -. "autocall" .-> ex
    ex --> extmp["Default-library source, dimensions, facts, views, summaries"]
    mac -. "sendmail" .-> bjob
    mac -. "sendmail" .-> ijob
    bjob --> hist
    ijob --> hist

    subgraph Banking
      acct["load_customer_accounts"]
      txn["daily_transaction_processing"]
      risk["credit_risk_scoring"]
      reg["monthly_regulatory_reporting"]
      pnl["customer_profitability"]
      snap["STG_BANK.CUST_ACCOUNTS_DAILY"]
      trans["CURATED.DAILY_TRANSACTIONS"]
      scores["CURATED.RISK_SCORES"]
      feed["RAW_BANK.TXN_FEED_YYYYMMDD"]
      rates["RAW_BANK.DAILY_RATES"]
      exc["STG_BANK.ACCT_EXCEPTIONS"]
      txnout["CURATED: TXN_ANOMALIES, RUNNING_BALANCES"]
      riskout["CURATED.RISK_MIGRATION; REPORTS.RISK_SUMMARY"]
      rwa["REPORTS.MONTHLY_RWA"]
      regout["REPORTS: DELINQUENCY_AGING, LLP_COVERAGE, CAPITAL_ADEQUACY; REG_REPORT workbook"]
      pnlout["REPORTS: CUSTOMER_PNL, SEGMENT_PROFITABILITY, BRANCH_PROFITABILITY; PROFITABILITY workbook"]
    end
    lrun -. "ordered local run" .-> acct
    lrun -. "ordered local run" .-> txn
    lrun -. "ordered local run" .-> risk
    lrun -. "ordered local run" .-> reg
    bjob -. "step 1" .-> acct
    bjob -. "step 2" .-> txn
    bjob -. "step 3" .-> risk
    bjob -. "step 4" .-> reg
    ora -->|"CUST_ACCOUNTS, CUST_DEMOGRAPHICS"| acct
    ora -->|"BUREAU_SCORES, PAYMENT_HISTORY, COLLATERAL"| risk
    ora -->|"LOAN_DETAILS"| reg
    ora -. "header only: COLLATERAL" .-> reg
    ora -. "header only: COST_OF_FUNDS" .-> pnl
    source --> feed
    source --> rates
    source -->|"history seed"| trans
    rates -. "header only" .-> acct
    bfmt --> acct
    bfmt -->|"seed metadata; header cites catalog"| txn
    mac -. "validation / counts / alerts / locks / export" .-> acct & txn & risk & reg & pnl
    acct --> snap & exc
    snap --> txn & risk & reg & pnl
    feed --> txn
    trans -->|"prior data for anomaly stats"| txn
    txn -->|"append"| trans
    txn --> txnout
    trans --> pnl
    trans -. "header only" .-> reg
    risk --> scores & riskout
    scores --> pnl
    reg --> rwa & regout
    rwa -->|"read back for capital ratios and workbook"| reg
    pnl --> pnlout

    subgraph Insurance
      clm["claims_processing"]
      val["policy_valuation"]
      pol["RAW_INS.POLICIES"]
      claims["RAW_INS.CLAIMS_FEED_YYYYMMDD"]
      fact["RAW_INS.CLAIMS and RAW_INS.PREMIUMS"]
      clmout["STG_INS: CLAIMS_REGISTER, CLAIMS_REVIEW_QUEUE, FRAUD_ALERTS"]
      valout["STG_INS.POLICY_VALUATION; REPORTS.LOSS_RATIO_SUMMARY"]
      reserve["REPORTS.RESERVE_ADEQUACY"]
    end
    ijob -. "step 1" .-> clm
    ijob -. "step 2" .-> val
    mac -. "validation / counts / alerts" .-> clm & val
    ifmt --> clm & val
    pol --> clm & val
    claims --> clm
    fact --> val
    tera -->|"FRAUD_INDICATORS"| clm
    tera -. "header only: ACTUARIAL_TABLES" .-> val
    clm --> clmout
    val --> valout
    val -. "header only: no write" .-> reserve
```

| Producer / consumer | Code-level flow and contract differences |
| --- | --- |
| Account snapshot | Oracle accounts inner join demographics → `WORK.ACCT_RAW` → daily replacement of `STG_BANK.CUST_ACCOUNTS_DAILY` and `WORK.ACCT_EXCEPTIONS`; exceptions conditionally insert into permanent `STG_BANK.ACCT_EXCEPTIONS`. The snapshot also feeds local `WORK.ACCT_SUMMARY`. `RAW_BANK.DAILY_RATES` is seeded and declared but never read by this program. **Four distinct downstream pipeline readers** use the snapshot: transactions, scoring, regulatory reporting and profitability. |
| Transactions | Dated feed → `WORK.TXN_VALIDATED` / `TXN_REJECTED`; valid transactions left join snapshot → `WORK.TXN_ENRICHED` → `WORK.TXN_WITH_BALANCE`. Prior `CURATED.DAILY_TRANSACTIONS` → `WORK.TXN_STATS`; join with current balances → `WORK.TXN_ANOMALIES`. Append transactions under an intended lock and anomalies conditionally; replace `CURATED.RUNNING_BALANCES`. Profitability reads daily transactions; regulatory reporting only declares that input. No pipeline consumer reads the anomaly or running-balance table. |
| Credit scoring | Snapshot, latest bureau record on or before score date, payment history and collateral → `WORK.SCORE_INPUT` → `WORK.SCORED`; scored records join snapshot → `WORK.RISK_MIGRATION`. Append scores and migrations; summarize scored rows into `REPORTS.RISK_SUMMARY`. Profitability reads scores; monthly regulatory reporting does **not** read them (its RWA uses account balances and loan LTV). |
| Regulatory reporting | Month-end snapshot and Oracle loan details → `MONTHLY_RWA`, `DELINQUENCY_AGING`, `LLP_COVERAGE` in `REPORTS`; those three feed workbook sheets. `MONTHLY_RWA` feeds `CAPITAL_ADEQUACY`; capital is not a workbook sheet. No executable reads of declared transactions or standalone collateral; no separate LCR/charge-off output is implemented. |
| Profitability | Snapshot at month end → `WORK.INTEREST_INCOME`; period transactions → `WORK.FEE_INCOME`; latest eligible score date → `WORK.ECL`. BY customer merge → `REPORTS.CUSTOMER_PNL` → segment and branch summaries. Segment summary is passed to `PROFITABILITY_YYYYMM.xlsx` (not declared). No executable `ORA_DW.COST_OF_FUNDS` read. Not invoked by the banking driver. |
| Claims | Dated feed and active-policy hash → `WORK.CLAIMS_VALID` / `CLAIMS_INVALID`; valid records + Teradata fraud indicators → `WORK.FRAUD_CHECK` → `FRAUD_ALERTS`, `AUTO_ADJUDICATED` and `MANUAL_REVIEW`. Combine adjudication streams in `WORK.CLAIMS_COMBINED` for register append; append review queue and conditionally fraud alerts. No subsequent consumer of these permanent outputs is in scope. |
| Policy valuation | Policies → `WORK.INFORCE`, raw claims → `WORK.CLAIMS_EXP`, premiums → `WORK.PREMIUM_COLL`; BY policy merge → `STG_INS.POLICY_VALUATION` → `REPORTS.LOSS_RATIO_SUMMARY` (rewritten in a second DATA step). Does not read actuarial tables or the claims register, or write a separate `REPORTS.RESERVE_ADEQUACY` table. Both insurance jobs share raw policies, not each other's outputs. |
| Batch drivers / example | Each driver maintains session-local `WORK.BATCH_CONTROL` and appends to shared `ARCHIVE.BATCH_HISTORY`; execution order is not evidence of table lineage. The example's inline `SOURCE` feeds `OPTION1` / `OPTION2` → `DIM_ACCT`, `JOINED` and (with inline `DIM_ACCT_NAMES`) `V_DIM_ACCT`; `OPTION2` and `DIM_ACCT` feed `FACT_STORES` (hash demo then SQL replacement); `FACT_STORES` and `V_DIM_ACCT` feed `V_FACT_STORES`. `SUM1`, `SUM2`, `SUM3` roll up `OPTION1`, `JOINED`, `V_FACT_STORES` respectively; `CONTENTS` supplies dynamic column metadata. No batch edge. |

### External connections and libraries

| Interface | Production vs local |
| --- | --- |
| Oracle `ORA_DW` | `ORACLE` SAS/ACCESS, path `FINPROD`, schema `DW_BANKING`, read-only, credentials supplied as `ora_uid` / `ora_pwd` macro variables. Local implicit BASE stand-in `&DATA_ROOT/oracle_dw`, six seeded tables. |
| Teradata `TERA_DW` | `TERADATA` SAS/ACCESS, database `ANALYTICS`, read-only, credentials supplied as `tera_uid` / `tera_pwd` macro variables. Local implicit BASE stand-in `&DATA_ROOT/teradata_dw` is declared but not seeded. |
| SQL Server | `Macro/libname_sqlsvr.sas` validates arguments via `%parmv` then emits `LIBNAME … ODBC`; it uses a trusted connection, default schema `dbo`, and defaults the database to `<libref>_<prod|dev>` based on `METAPORT`. Neither autoexec nor the pipelines call it, and there is no seeded analog. Treat as a utility capability, not a required pipeline source. |
| File-based BASE libraries | Both autoexecs map `RAW`, `RAW_BANK`, `RAW_INS` to `raw[/banking or /insurance]`; `STAGING`, `STG_BANK`, `STG_INS` to `staging[/banking or /insurance]`; `CURATED`, `REPORTS`, `ARCHIVE` to `curated`, `reports`, `archive`; `BANKING`, `INSURANCE`, `COMMON` to `formats/banking`, `formats/insurance`, `formats/common`. Production root is `/data/sas` and the three RAW bindings are read-only; local `SAS_DATA_ROOT` defaults to the same path but makes RAW writable for CSV seeding. Dated feeds are read as landed SAS tables; upstream flat-file landing is an external handoff. |
| Other services | Control-M and its business calendars; SMTP via `%sendmail`; XLSX writing via SAS/ACCESS PC Files; SAS dataset locking. None is a confirmed end-to-end production integration in the container. |

### Shared SAS runtime

- **Autoexec:** production sets `ENVIRONMENT`, `BASE_PATH`, `LOG_PATH`, `REPORT_PATH`, `ARCHIVE_PATH`, `CURR_DT`, `CURR_YM`, `PREV_YM`, `FY_START`, `EMAIL_DL`, `EMAIL_ONCALL`, `MAX_OBS_WARN` and `ABORT_ON_ERR`. Production derives business-date defaults from the system date, uses the prior calendar month for `PREV_YM`, and initializes `FY_START` to the current year's start. Local adds `REPO_ROOT` / `DATA_ROOT` from `SAS_REPO_ROOT` / `SAS_DATA_ROOT`, uses `31JAN2024`, sets **both** period variables to `202401` for the fixture, and fixes `FY_START` at `01JAN2024`. Both set `YEARCUTOFF=1920`, `NOFMTERR` and `NOERRORABEND`.
- **Includes and autocall:** batch jobs include deployed production autoexec, then dynamically `%include "&program"`; included programs self-invoke. Production `SASAUTOS` searches the deployed SASMacro directory, shared `/opt/sas/custom/macros`, and SAS defaults; local points at `&REPO_ROOT/Macro` and defaults. All seven pipeline sources explicitly include `parmv` and `nobs` (regulatory includes but doesn't call `nobs`). Accounts and transactions include `lock`; only transactions calls that included implementation. Scoring calls `lock` without an explicit include (autocall or earlier definition in the same session); batch drivers also rely on availability of `sendmail`. Claims includes `sendmail`, and the account loader conditionally includes it for >100 exceptions. Regulatory and profitability include/call `export_xlsx`, whose checked-in body delegates to `%export_dbms`. Worker include paths remain hard-coded; changing local roots does not retarget every include.
- **Catalogs:** both autoexecs set `FMTSEARCH=(BANKING INSURANCE COMMON WORK LIBRARY)`; `Formats/banking_formats.sas` and `Formats/insurance_formats.sas` build `BANKING.FORMATS` and `INSURANCE.FORMATS` at hard-coded `/data/sas/formats/…` locations. No committed `COMMON.FORMATS` builder. Local banking drivers explicitly build the banking catalog before importing CSVs; batch drivers do not build either catalog. The transaction header names `BANKING.FORMATS` but the program has no direct custom-format call; the local feed carries format metadata from seeding. See the type catalog below for explicit applications.
- **Fixture execution:** `Data/run_local_banking.sas` includes formats → seed loader → no-op sendmail → the four banking programs. `docker/sas/run_banking.sas` also applies `docker/sas/env_overrides.sas` before the programs and uses shim utilities installed under the hard-coded macro path; `docker/sas/export_golden.sas` exports the selected banking outputs. Neither fixture driver invokes the production batch drivers.

## 4. Data types and SAS constructs

### Static construct counts

Case-insensitive source pattern counts after stripping SAS comments (`/* … */`, `* … ;`, `%* … ;`). `DATA`, `PROC`, `BY`, `RETAIN` and `LIBNAME` count matching statements; in particular SQL `GROUP BY` and `ORDER BY` do not count as DATA step `BY`. `FIRST.` and `LAST.` count variable references. Macro counts are definition and **user-defined invocation sites**, not expanded calls or built-in macro operations such as `%PUT` and `%SYSFUNC`. `&var` counts occurrences, including multiple on one line and interpolated strings. Error counts distinguish `%GOTO`, a live `&SYSERR` reference, and a live `&SYSCC` reference. Includes are counted once per source statement even if reused, nested or conditional. This is static source analysis, not a runtime execution count.

| Module | DATA | SQL | MEANS | FREQ | APPEND | EXPORT | FORMAT | Direct hash | RETAIN | BY | FIRST. | LAST. |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| load_customer_accounts | 1 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| daily_transaction_processing | 3 | 3 | 0 | 0 | 2 | 0 | 0 | 0 | 1 | 1 | 1 | 0 |
| credit_risk_scoring | 1 | 2 | 1 | 0 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| monthly_regulatory_reporting | 0 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| claims_processing | 4 | 1 | 0 | 0 | 3 | 0 | 0 | 1 | 0 | 0 | 0 | 0 |
| policy_valuation | 2 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 1 | 0 | 0 |
| customer_profitability | 1 | 3 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 1 | 0 | 0 |
| run_daily_banking | 1 | 1 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| run_daily_insurance | 1 | 1 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Parent-Child-Index | 9 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |

| Module | %MACRO defs | Macro calls | &var | LIBNAME | %INCLUDE | %GOTO | &SYSERR | &SYSCC |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| load_customer_accounts | 1 | 7 | 21 | 0 | 4 | 1 | 0 | 0 |
| daily_transaction_processing | 1 | 7 | 21 | 0 | 3 | 2 | 0 | 0 |
| credit_risk_scoring | 1 | 9 | 10 | 0 | 2 | 0 | 0 | 0 |
| monthly_regulatory_reporting | 1 | 5 | 25 | 0 | 3 | 0 | 0 | 0 |
| claims_processing | 1 | 7 | 19 | 0 | 3 | 2 | 0 | 0 |
| policy_valuation | 1 | 5 | 20 | 0 | 2 | 0 | 0 | 0 |
| customer_profitability | 1 | 4 | 13 | 0 | 3 | 0 | 0 | 0 |
| run_daily_banking | 2 | 7 | 58 | 0 | 2 | 0 | 0 | 3 |
| run_daily_insurance | 2 | 4 | 52 | 0 | 2 | 0 | 0 | 3 |
| Parent-Child-Index | 1 | 6 | 8 | 0 | 0 | 0 | 0 | 0 |

The regulatory and profitability programs actually invoke `%export_xlsx` three times and once respectively, rather than containing `PROC EXPORT` directly. The hierarchy example invokes hash-generation/lookup macros and uses `PROC SUMMARY` three times, not `PROC MEANS`. There is no direct `PROC FREQ` in the inventory. Format scripts each run one `PROC FORMAT` and bind one implicit BASE library. Production autoexec has 14 `LIBNAME` statements (12 implicit BASE, one ORACLE, one TERADATA); local has 14 implicit BASE. The SQL Server helper contains one live ODBC binding. Banking's failure-email text says “SYSERR” but both drivers check `&SYSCC`; this is not a direct `&SYSERR` check.

### Input CSV schemas

All nine input CSV headers under `Data/csv/` were sampled and reconciled with `Data/load_seed_data.sas` (not inferred solely from sample values). CSV has no intrinsic types. SAS reads character columns into fixed lengths and stores dates and other numerics as SAS numeric values; the SQL types below express intent. Dates are `DDMONYYYY` parsed with `date9.`; preserve blank character fields, blank numerics and SAS missing `.` according to each column's contract. Preserve codes with leading zeroes and distinguish ratios stored as fractions from percentages already stored as percentage points.

| Input CSV relative to `Data/csv/` | Character / string | Date | Integer-valued numeric | Decimal / fractional numeric |
| --- | --- | --- | --- | --- |
| `oracle_dw/CUST_ACCOUNTS.csv` | ACCOUNT_ID, CUSTOMER_ID, ACCOUNT_TYPE, ACCOUNT_STATUS, BRANCH_ID, OFFICER_ID | OPEN_DATE, CLOSE_DATE, LAST_ACTIVITY_DATE | — | CURRENT_BALANCE, AVAILABLE_BALANCE, CREDIT_LIMIT, INTEREST_RATE |
| `oracle_dw/CUST_DEMOGRAPHICS.csv` | CUSTOMER_ID, FIRST_NAME, LAST_NAME, SSN_HASH, CUSTOMER_SEGMENT, REGION_CODE, PRIMARY_EMAIL, PHONE_NUMBER | DATE_OF_BIRTH | RISK_RATING | — |
| `oracle_dw/BUREAU_SCORES.csv` | CUSTOMER_ID | SCORE_DATE | FICO_SCORE, VANTAGE_SCORE, BUREAU_INQS_6MO, BUREAU_TRADES_OPEN, BUREAU_DEROGS, BUREAU_OLDEST_TRADE_MO | BUREAU_UTIL_PCT |
| `oracle_dw/PAYMENT_HISTORY.csv` | ACCOUNT_ID | — | PMT_ONTIME_12MO, PMT_LATE_30_12MO, PMT_LATE_60_12MO, PMT_LATE_90_12MO, MAX_DAYS_PAST_DUE_EVER, MONTHS_SINCE_LAST_DPD | AVG_PMT_RATIO_12MO |
| `oracle_dw/COLLATERAL.csv` | ACCOUNT_ID | LAST_APPRAISAL_DATE | — | COLLATERAL_VALUE |
| `oracle_dw/LOAN_DETAILS.csv` | ACCOUNT_ID, LOAN_PURPOSE | ORIG_DATE | TERM_MONTHS, DAYS_PAST_DUE | ORIG_AMOUNT, LTV, PAST_DUE_AMOUNT, ALLOWANCE_AMT |
| `raw_bank/DAILY_RATES.csv` | RATE_TYPE | RATE_DATE | — | RATE_VALUE |
| `raw_bank/TXN_FEED_20240131.csv`, `curated/DAILY_TRANSACTIONS.csv` (same schema) | TRANSACTION_ID, ACCOUNT_ID, TRANSACTION_TYPE, CHANNEL, MERCHANT_CATEGORY, DESCRIPTION, CURRENCY_CODE | TRANSACTION_DATE, POST_DATE | — | TRANSACTION_AMOUNT |

Use explicit decimal precision for currency and unit-aware decimals for rates, with parity tests around boundary rounding. Keep code/hash/contact fields as strings (e.g., loader lengths `ACCOUNT_ID $12`, `CUSTOMER_ID $10`, `SSN_HASH $32`, `MERCHANT_CATEGORY $4`); treat identity and contact attributes as sensitive. No CSV schema is supplied for Teradata, insurance feeds or profitability's declared cost-of-funds source.

### Format and informat catalog

| Kind | Observed use |
| --- | --- |
| Date input and rendering | `date9.` informat in CSV ingestion and format for dates; `yymmdd8.` passed to `INPUTN` for `YYYYMM01` in regulatory/profitability; `yymmddn8.` renders compact dated feed/batch names; `yymmn6.` renders a year-month; `datetime20.`, `time8.` and `B8601DT.` render timestamps/durations/batch IDs. SAS date/day and datetime/second values have a 1960 epoch; preserve `INTNX` alignment and `INTCK` boundary counting, not just display strings. |
| Currency, percentages and numeric display | `dollar18.2` for row-level currency and `dollar20.2` for larger totals (no `dollar12.2` use in inspected pipeline/seed sources). `percent8.4` for scoring rates and ROA, `percent8.2` for policy ratios, `percent10.4` for seeded rates. Numeric widths include `8.4` for LTV, `8.2` for coverage/capital ratios, `5.1` for utilization text, `4.` for fraud-score text. Rendering must not change calculation precision or scale; some numeric percentage-point fields are already multiplied by 100. |
| BANKING.FORMATS (9) | `$ACCTTYPE`, `$ACCTSTAT`, `RISKRATE`, `$TXNCAT`, `DELQBKT`, `BALRANGE`, `$REGION`, `$CUSTSEG`, `$LNPURP`. Account loading explicitly attaches account type/status, risk rating, segment and region. Seed loader also attaches transaction category, loan purpose and delinquency bucket formats; `BALRANGE` is defined but not directly applied by the seven modules or seed loader. |
| INSURANCE.FORMATS (5) | `$POLTYPE`, `$CLMSTAT`, `$RISKCAT`, `$COVTYPE`, `LOSSRANGE`. Valuation attaches policy type and risk category; claims attaches claim status. Coverage type and loss range are defined, not directly applied by those modules. |

Store raw codes and amounts separately from labels. For catalogs translated to data, test SAS `OTHER` fallbacks, missing inputs, and inclusive/exclusive range endpoints. Check `PROC MEANS CLASS` group membership when formatted labels collapse multiple codes.

## 5. Complexity ranking (least to most complex)

The ranking weights stateful behavior and regulatory validation more heavily than source length or raw construct counts. For example, the account loader has the highest fan-out but simpler row-local logic than daily transactions; policy valuation and regulatory reporting are close by construct count, with regulatory reporting requiring stronger output controls. This ranks engineering/validation effort, not dependency order.

| Rank | Module | Justification |
| ---: | --- | --- |
| 1 | load_customer_accounts | One DATA step over a straightforward join, filters, row-local metrics and exception routing. No retained balance or runtime lock call. **Four downstream modules** make the snapshot schema and date-grain contract important despite low transformation complexity. |
| 2 | policy_valuation | Three SQL blocks, two DATA steps, keyed BY merge and `MEANS`; earned premium and 12-month claims/IBNR logic need date and ratio parity. No hash/locking or identified downstream module. Confirm reserve/actuarial header gaps with owners. |
| 3 | monthly_regulatory_reporting | Four SQL blocks and three exports; no procedural row state and no downstream module. Month-end joins, RWA buckets, capital thresholds, LLP logic and regulator-facing output raise validation burden. |
| 4 | customer_profitability | Three input branches, latest eligible model score, BY merge, two summaries and workbook. Financial tie-outs and cross-pipeline temporal/schema dependencies add risk; no known downstream module. **Dependency-gated on banking steps 1–3** (snapshot, transactions, risk scores), not on the regulatory report. |
| 5 | claims_processing | Active-policy hash, fraud lookup, ordered adjudication rules, three cumulative appends and conditional notifications. Preserve duplicate-key lookup and missing policy/indicator behavior plus routing precedence; manual review and fraud queues have operational consequences. |
| 6 | daily_transaction_processing | Highest order-sensitive state: account partition, `RETAIN` and `FIRST.`, signed amount rules, seeded rolling anomaly statistics, conditional writes and intended locking. Cumulative history must be replay-safe and compatible with profitability. |
| 7 | credit_risk_scoring | Multiple inputs, as-of bureau selection, WOE bins, logistic PD, LGD/EAD, rating migration, four lock calls and two appends. Profitability consumes expected loss. Highest model-governance burden: independently validate approved model version, thresholds, fallbacks and numerical behavior before cutover. |

Start with account staging; then transactions and scoring can be developed against that contract independently (the SAS driver serializes them but scoring does not read transactions). Regulatory reporting can be developed once snapshot and loan inputs are stable. **Insurance is a parallel track** with distinct inputs; claims and valuation can be developed in parallel after the raw contracts are confirmed, even though the current master runs them in sequence. Shared platform libraries, reporting access and batch history still need coordination.

## 6. Migration target mapping

Target choices follow the [README's construct mapping](README.md#sas-constructs-used). Use dbt on Databricks or Snowflake for declarative models; introduce Python or workflow tasks for behavior not expressible as a relation. The Snowflake alternatives below are equivalents, not requirements to deploy both.

| SAS construct | Modern equivalent and parity concern |
| --- | --- |
| DATA step | dbt SQL models for projections, filtering, conditional outputs and joins; Python transforms where needed. Publish accepted/rejected relations explicitly; model SAS missing-value and length semantics. |
| PROC SQL / `CALCULATED` | Databricks SQL/dbt SQL (or Snowflake SQL). Use CTEs for alias dependencies and test aggregate grain, NULL comparison, `CASE` branches and date filters. |
| PROC MEANS / PROC FREQ / PROC SUMMARY | Databricks SQL aggregations, `GROUP BY` / `GROUPING SETS` / counts and windowed percentages; preserve `NWAY`, formatted grouping, and per-variable nonmissing counts. |
| PROC APPEND / insert / locking | Delta Lake `MERGE` with unique business keys and explicit columns (or Snowflake `MERGE`); design idempotency deliberately because SAS APPEND permits duplicates. Combine staged commits and workflow-level write concurrency controls; do not rely on FORCE-like schema loss. |
| RETAIN, BY, FIRST., LAST. | Deterministic window partitions/order: `ROW_NUMBER`, `LAG`/`LEAD` and cumulative `SUM … ROWS` seeded with the opening balance. DATA step BY merges map to joins only after checking sort order and key cardinality. |
| `declare hash` / macro-generated lookup | Spark broadcast joins for validated small dimensions, SQL joins or Python dictionaries for bounded transforms. Test lookup misses, duplicate keys and associative state explicitly. |
| PROC FORMAT, FORMAT, INFORMAT | dbt seeds + `CASE` / lookup joins for custom catalogs; native parse/format functions for dates and display. Keep canonical codes and financial values in typed columns, not just formatted text. |
| PROC EXPORT / `%export_xlsx` | Databricks notebook or Python `openpyxl` task; publish controlled artifacts and verify filenames, sheet names, cell values and types. |
| LIBNAME (ORACLE, TERADATA, ODBC, BASE) | Governed Unity Catalog external tables or connector-ingested Delta tables; Snowflake equivalents are managed ingestion and staged/external tables as appropriate. Replace local BASE datasets with registered tables, volumes or object storage; keep warehouse connections and credentials outside code. |
| %INCLUDE / SASAUTOS | dbt `ref()` for model dependencies, `source()` for external inputs, and Databricks Workflows for non-SQL execution, scheduling and notifications. Avoid re-creating implicit same-session state. |
| %MACRO, %MEND and calls / &var | dbt macros or Python functions; explicit workflow parameters and dbt vars/Jinja for dates, run IDs, periods and environments. Put validation at job boundaries. |
| %GOTO, SYSERR/SYSCC, ABORT_ON_ERR | Workflow task failures, explicit retry/skip gates and dbt tests/on-run-end hooks; record durable per-step status and distinguish expected business rejects from technical failure. |
| %sendmail | Databricks alerts or PagerDuty, routed by failure/threshold; provide run IDs and links to logs rather than sending sensitive rows. |
| Indexed hierarchy example (`SET … KEY=`, metadata-generated levels) | Recursive CTE or bounded hierarchy expansion, stable dimensional joins and grouping sets; guard against cycles and confirm whether this standalone example needs migration. |

## 7. Risks and recommendations

1. **Separate real dependencies from sequential batch coupling.** `run_daily_banking.sas` does a serial `%INCLUDE` of steps 1–4 in a shared SAS session, sets `CURR_DT` for children, detects `SYSCC > 4`, restores prior `SYSCC`, and skips later steps on failure when `ABORT_ON_ERR=Y`. `restart_from` skips by step number, not by validated output version; both drivers append to shared batch history. Child `%GOTO` exits and log messages do not themselves establish the status that the parent will see; test failure propagation and notification independently of table parity. Move to dependency-aware scheduling with explicit run date/period, partition completeness, auditable statuses and idempotent writes. Test concurrent writers to archive/curated tables. Confirm deployed include paths and casing (repository `Programs/` and `Macro/` differ from deployed paths).
2. **Resolve the schedule mismatches with operations.** The daily banking driver unconditionally includes weekly scoring and monthly regulatory reporting; it does not gate on Sunday or the third business day. Daily insurance also includes monthly valuation without a fifth-business-day gate. Master launch times differ from individual daily job header times, and profitability has a separate monthly header schedule. Obtain actual Control-M definitions, calendars, time zones, late-feed policy and backfill SLAs. Agree on whether master and standalone jobs coexist. In the target, preserve month-end snapshots and as-of scores: the SAS snapshot is replaced daily, and a month-end filter is not a retention policy. Do not equate `run_date` with `PREV_YM` (set by autoexec, not recomputed by the parent).
3. **Require independent credit model and regulatory validation.** Lock `CRM-2023-Q4-v2` coefficients, WOE bins, score-date source versions, cutoffs and approved tolerances. The scorecard is in code; changing the macro's model ID does not select different coefficients. Compare account-level PD, LGD, EAD, expected loss, rating migrations, boundary values, missing-data fallbacks and duplicates/as-of joins; tie summaries to source balances and expected loss. Separately validate reported RWA, delinquency buckets, provision coverage and capital ratios with regulatory owners. The current regulatory SQL uses placeholder capital constants and treats zero aggregate RWA as passing the threshold status; confirm production GL lineage and required missing/zero handling rather than treating this example as a filing specification.
4. **Use the Docker goldens as a baseline, not full acceptance.** On a disposable volume run `docker compose -f docker/compose.yml build` and `docker compose -f docker/compose.yml run --rm sas`. The default run rebuilds `/data/sas`; keeping prior state can double appended data. Retain `/data/sas/golden/` with `manifest.json`, `row_counts.csv`, `controls.csv` and logs; pin estate/runtime revisions and business date **31JAN2024**. `docker/sas/export_golden.sas` exports **eight**, not all, permanent outputs; `docker/expected/row_counts.csv` expects 466 snapshot rows, 32 exceptions, 18,903 transactions, 46 anomalies, 236 scores, 59 RWA, 70 delinquency and 6 LLP rows. Compare keyed rows, schema, nulls and controls (anomaly mix, transaction amount, score count, RWA) in addition to counts. Exclude or normalize runtime timestamps where appropriate. Add baselines for running balances, risk migration and summary, capital adequacy, insurance, profitability, plus production-only connectors, workbook rendering, locks and alerts. The Docker workbook shim emits CSVs, not native XLSX. This assessment uses the checked-in baseline contract; it does not establish an independently rerun golden result.
5. **Treat schema and header drift as explicit decisions.** The Docker override addresses the local exception insert mismatch (five-column shell versus 29-column source, with the DATA-step drop removing exception fields from both outputs). The history seed makes `PROC APPEND FORCE` drop nine transaction enrichment columns, including `CUSTOMER_ID` needed by profitability; establish an explicit production contract and reconcile any intentional differences. Determine whether to reproduce or fix legacy semantics such as the anomaly history's lower date bound without an upper bound and profitability's `MAX` segment/region/branch fields (not literally selection from the largest account). Confirm absent header interfaces (rates, regulatory transaction/collateral inputs, actuarial/reserve output and cost of funds) with owners rather than silently implementing them.
6. **Verify macro deployment contracts.** Checked-in `%export_xlsx` accepts `PATH=` and no `SHEET=`, while report callers pass `FILE=` and `SHEET=`. Checked-in `%sendmail` does not accept the callers' `BODY=`; checked-in `%lock` clears with `ACTION=CLEAR`, while transaction/scoring callers pass a positional `unlock`. Local replacements/shims can mask these differences. Obtain the deployed implementations and confirm actual side effects; test their target equivalents rather than assuming the source call signatures work unchanged in production.
