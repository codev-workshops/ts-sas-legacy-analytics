# Migration decisions: SAS constructs redesigned, not translated

This is the running register for the whole migration. Phase 2 covers `Macro/` and the SAS
infrastructure around it. Later phases add their rows (ODS/PROC REPORT in Phase 4, the batch
and Control-M chain in Phase 5).

Legend:
- **Ported**: a Python function in `migration/utils/` with SAS-equivalent behaviour, tested in `tests/test_macros.py`.
- **Replaced**: the job is done by a platform feature; no Python equivalent of the macro exists.
- **Dropped**: no data-processing meaning outside SAS.

## Platform-level redesigns

| SAS construct | Replacement | Why |
|---|---|---|
| Macro variables (`%let`, `&CURR_DT`, `%global`, `symput`) | `config.settings.Settings` fields and properties; job parameters are function arguments | Python scoping replaces global macro scope; no text substitution |
| `%parmv` + `&parmerr` / `%goto quit` | `utils.macros.parmv` raises `ParmError` | Fail loud: SAS only logged the error and the caller had to check `&parmerr` |
| `LIBNAME` / `WORK` library | Delta paths or Unity Catalog tables, JDBC sources (Phase 1); WORK = Spark temp views or plain DataFrames | |
| `%lock` (LOCK statement with retry and timeout) | Delta ACID transactions with optimistic concurrency. Writers use `write_table` (an atomic overwrite) or `MERGE`. Concurrent-writer conflicts raise `ConcurrentModificationException` and are retried by the workflow task (Phase 5) | Delta readers always see a consistent snapshot, so the read/write exclusion `%lock` provided is built in |
| `%sendmail` (SMTP from a metadata dataset) | `utils.alerting.send_alert`: SNS topic per distribution list, or a log sink locally. Job-failure notifications move to the workflow definition | Recipients are managed on the topic, not in code. Delivery failures raise `AlertError` |
| `SYSERR`/`SYSCC` checks, `%abort`, `%goto` | Python exceptions; the workflow marks the task failed and stops downstream tasks | |
| `%include` chains, `BatchJobs/*.sas`, `RunAll`, `batch_submit`, `stp_batch_submit`, `marker` files, Control-M | Databricks Workflow / Airflow DAG under `migration/workflows/` (Phase 5): dependencies, retries, restart-from-task | |
| Stored processes (`stp_*`) | Databricks jobs with parameters, or a notebook / SQL dashboard for interactive requests | No STP server |
| OS utilities (`x` commands, `dirlist`, `create_directory`, `delete_file`, `execpath`) | `pathlib`/`os`/`shutil` on the driver, `dbutils.fs` on Databricks | |
| Identity lookups (`queryActiveDirectory`, `useridToEmail`) | Workspace identity / SCIM API, or a group-mail distribution list on the SNS topic | No LDAP binding in data jobs |
| Credentials (`getpassword`, `&ora_pwd`) | Environment variables injected from a secret scope (`ORA_UID`/`ORA_PWD`, `TERA_UID`/`TERA_PWD`) | |
| `options mprint mlogic symbolgen`, `%dump_mvars`, `%symget`, `optsave`/`optload`/`optval`, `handle`, `bench` | Python `logging`; Spark conf is set once in `config/spark.py` | Debug aids for the macro processor |
| `logparse`, `log2pdf` | Structured logging, plus the workflow run's task status and logs | Parsing SAS logs to find errors is unnecessary when errors raise |
| ODS (`ods listing/html/pdf/rtf/excel`, `ods output`, `ods trace`, `proc printto`); used by RunAll, log2pdf, pagexofy, txt2pdf/txt2rtf and the PROC PRINT/REPORT outputs | Report results become DataFrames written as Delta tables. Rendered outputs (Phase 4): pandas → openpyxl for XLSX, ReportLab-style PDF rendering, Databricks SQL dashboards for interactive views. `ods output` → the DataFrame itself. `proc printto` and the log destinations → Python `logging` | ODS is SAS's output-delivery layer; Spark has no output system to map it to, and the data and its rendering are separated instead |
| Statistical file exports (`export_spss`, `export_stata`) | `pyreadstat.write_sav` / `write_dta` on the driver (from `toPandas()`) when a consumer needs them; not part of the nightly jobs | None of the estate's programs call them |
| `export_saphari`, `export_rldx` | Out of scope: target-system specific (Saphari / RLDX loaders over SQL Server) | Not called by the estate; would be a new integration |
| `export_xlsx` / `export_csv` / `export_dlm` / `export_tab` / `export_dbms` / `export` | Phase 4: `df.write.csv`, pandas → openpyxl for XLSX | Called by `monthly_regulatory_reporting.sas` and `customer_profitability.sas` |

## Macro/ inventory

| Macro | Decision | Python / replacement |
|---|---|---|
| nobs | Ported | `macros.nobs(spark, settings, data, where=)`. A missing table raises `ParmError` (SAS `nobs_rc=-1`) |
| empty, check_if_empty | Ported | `macros.empty` reads at most one row. `check_if_empty` is the same function |
| kill | Ported | `macros.kill(lib=, save=, delete=, data=)`: WORK = temp views; lakehouse = Delta tables; read-only and JDBC libraries are left untouched, as SAS does |
| transpose | Ported | `macros.transpose(by=, var=, id=, prefix=, name=, col=, copy=)` with PROC TRANSPOSE semantics |
| parmv | Ported | `macros.parmv` (valid list, POSITIVE/NONNEGATIVE, `0 1` aliases, `_req`, `_words`, `_case`, `_def`, `_msg`) |
| seplist | Ported | `macros.seplist`. It builds the `Lev1–LevN` column lists in Parent-Child-Index |
| squote | Ported | `macros.squote` |
| varlist, varlist2, varexist | Ported | `macros.varlist`, `macros.varexist` (`varlist2`'s filters are list comprehensions over `df.schema`) |
| get_dups | Ported | `macros.get_dups(proc="MEANS" or "SQL")` |
| IsNum, IsNumD | Ported | `macros.is_num(col)` returns a struct of the IsNum flags (reads 32 characters, as `best32.` does) |
| IsNumM | Replaced | Macro-variable values are Python strings: `parmv(val="POSITIVE")`, or `float()` in a try block |
| hash_define, hash_lookup | Ported | `macros.hash_lookup`: a broadcast join with a null-safe key match. The first row wins (`replace=True` for REPLACE=R, `multidata=True` for MULTIDATA=Y). ORDERED= and HASHNAME= have no meaning for a join |
| hash_split_dataset | Replaced | `df.write.partitionBy(...)`, or a filter per value |
| create_format, fmtexist, fmtlist | Replaced (Phase 1) | `utils.formats.FormatCatalog.from_table(df)`, `catalog.formats`, the lookup tables |
| compare | Replaced | `DataFrame.exceptAll` plus the tolerance diff in the Phase 3 test harness |
| subset_data, attrib, CreateTableOrView | Replaced | `select`/`where`/`withColumnRenamed`; Delta tables or views via `spark.sql` |
| get_data_attr, get_lib_attr, guess_pk | Replaced | `df.schema`, `df.count()`, `DESCRIBE DETAIL`; `get_dups` on candidate keys |
| age, date_impute, create_datetime_range, time_interval, sql_datetime | Replaced | `months_between`/`datediff`, `make_date`/`coalesce`, `sequence()`; port on demand (no estate program calls them) |
| count_words, dedup_string, dedup_mstring, splitvar, justify, align_decimals, max_decimals, format_text | Replaced | Spark string functions (`split`, `array_distinct`, `lpad`/`rpad`, `format_number`) |
| get_permutations, randlist | Replaced | `crossJoin`, `itertools`; `rand(seed)` |
| loop, loop_control, execute_macro, get_parameters | Replaced | Python `for` loops, function calls, and `Settings` / job parameters |
| excel2sas | Replaced | `pandas.read_excel` → `spark.createDataFrame` |
| libname_sqlsvr, libname_attr_sqlsvr, realloc_concat_libs | Replaced | JDBC `Library` entries in `config/settings.py` |
| pagexofy, txt2pdf, txt2rtf, reduce_pixel | Replaced (Phase 4) | Report rendering (openpyxl / PDF) |
| lock | Not ported | Delta ACID (see above) |
| logparse, log2pdf, dump_mvars, symget, optsave, optload, optval, handle, bench | Not ported | Logging and Spark conf |
| stp_batch_submit, stp_seplist, stp_session, batch_submit, RunAll, RunAll_ControlTable, marker | Not ported | Workflow orchestration (Phase 5). `stp_seplist` corresponds to a list-typed job parameter |
| dirlist, create_directory, delete_file, execpath | Not ported | `pathlib` / `os` / `dbutils.fs` |
| queryActiveDirectory, useridToEmail, getpassword | Not ported | Identity API, distribution-list topics, secret scopes |
| export_spss, export_stata, export_saphari, export_rldx | Not ported | `pyreadstat` on the driver when needed; Saphari/RLDX are out of scope |
| export, export_csv, export_dlm, export_tab, export_dbms, export_sas, export_xlsx | Phase 4 | `df.write`, openpyxl |
| sendmail | Replaced | `utils.alerting.send_alert` |
| @TEMPLATE | Dropped | Header template |

## Behavioural notes

- **Reference data.** The macros themselves do not run on OpenSAS: every macro calls `%parmv`, whose `%if (&_val = 0 1)` OpenSAS rejects. So `docker/sas/export_macro_probe.sas` runs the SAS step each macro wraps on fixed sample data, and the tests compare against those outputs (`golden/macros__*.csv`). `parmv`, `seplist` and `squote` have no data-step equivalent. Their tests are derived from the macro source: same accepted values, same error text.
- **OpenSAS divergence.** `PROC DATASETS ... SAVE` deletes nothing in OpenSAS: it prints `UNSUPPORTED: ... save is not supported` and the run ends with rc 2. SAS 9.4 deletes every other member, which is what `%kill(save=)` relies on. The port follows SAS 9.4, and `tests/test_macros.py::test_kill_work` asserts it.
- **`transpose`.** All-numeric VAR lists come out as double. A mix of character and numeric VAR becomes string, with numerics written `BEST12.` and trimmed (a missing numeric becomes `.`) (SAS right-aligns them in BEST12.; OpenSAS rejects mixed VAR lists, so this is from the SAS 9.4 documentation). ID names follow VALIDVARNAME=V7: a numeric ID is `BEST12.` (`1`, not `1.0`; `1E-11`, `1.2345679E12`), invalid characters become `_`, and a name that starts with a digit gets a leading `_` when there is no PREFIX=. A repeated ID within a BY group raises `ParmError`, as PROC TRANSPOSE errors. ID names are case-insensitive (`q1` and `Q1` are one column, named by the first spelling); date and timestamp IDs use their DATE9./DATETIME18. text (`_31JAN2024`). `col=` follows `%transpose COL=`: COL1..n (or PREFIX1..n) are renamed in order to the listed names, extra columns keep their names, extra names log a warning, a name that would duplicate another column (case-insensitively) is skipped with a warning as SAS does ("already exists"), all renames apply at once so a swap works, and `col=` with `id=` raises `ParmError`. Date and timestamp VAR columns become SAS numbers (days or seconds since 01JAN1960) and are in the default VAR list; in a mixed list they become DATE9./DATETIME18. text. Other VAR types raise `ParmError`. `copy=` follows SAS 9.4: each BY group has max(observations, VAR variables) output rows, row n carries the COPY values of input row n, and rows past either end are missing-padded; the columns are BY, COPY, `_NAME_`, then the transposed ones (SAS 9.4 Output 73.10) (OpenSAS instead repeats the first row's COPY values; the port follows SAS 9.4). In a numeric-constant ID, `+`, `-` and `.` become `P`, `N` and `D` (`-1` → `_N1`, `2.5` → `_2D5`), and names are cut to 32 characters. `COLn` follows input order within each BY group, as PROC TRANSPOSE does. The input must therefore be in the order SAS would have read it, which the jobs make explicit with an `orderBy` before the call.
- **OpenSAS divergence: missing ID.** SAS 9.4 leaves rows with a missing ID out (with a WARNING). OpenSAS creates a column named `_` instead. The port follows SAS 9.4.
- **`BESTw.`** `formats.best(x, w=12)` / `best_str` follow the SAS rule: an integer when it fits in w columns, otherwise fixed or E notation, whichever shows more significant digits (ties: fixed). `macros__best.csv` checks it against `put(x, best12.)` and `put(x, best8.)`.
- **`get_dups`.** Missing keys group together (PROC MEANS MISSING and SQL GROUP BY both do this). Key names are matched case-insensitively. `proc="SQL"` returns `count` first and then every column; `proc="MEANS"` returns the keys, `count`, and the sum of each numeric non-key column.
- **`hash_lookup` and blanks.** A SAS character missing is a blank, so in SAS `''` and missing are the same key. In Spark they differ, so a job that relies on blank keys matching null keys must normalise them first (`nullif(trim(k), '')`).
- **`hash_lookup`.** "First row wins" uses the lookup DataFrame's current order. Jobs that depend on it sort the lookup first.

## Phase 3 — core pipelines

| SAS construct | Where | PySpark redesign | Why |
|---|---|---|---|
| `RETAIN` + `BY` + `first.ACCOUNT_ID` running balance | `daily_transaction_processing` | `PRE_TXN_BALANCE` at the group's first row + `sum(delta)` over `Window.partitionBy(ACCOUNT_ID).orderBy(ACCOUNT_ID, TRANSACTION_DATE, TRANSACTION_ID)`; a missing PRE/delta makes the rest of the group missing (SAS `+` propagates missing) | No sequential PDV in Spark; the window reproduces the BY order exactly |
| Lazy reads around `PROC APPEND` | `daily_transaction_processing`, `credit_risk_scoring`, `claims_processing` | `localCheckpoint(eager=True)` before appending | SAS steps run in sequence; a lazy Spark plan would re-read the appended Delta table (TXN_STATS must see pre-append history) |
| `PROC APPEND BASE= DATA= FORCE` | all appends | `utils.delta_io.proc_append`: create if absent, else conform to base columns (drop extras, null-fill) and Delta append. Like SAS, a rerun appends again (rows duplicate); `merge_into` exists for idempotent loads and the Phase 5 workflow must guard reruns | Delta's transaction log replaces `%lock` |
| `declare hash` + `find()` | `claims_processing` | `utils.macros.hash_lookup` (broadcast join, first key wins) | Same semantics as the hash load |
| `SET ... KEY=acct / UNIQUE` inside `DO WHILE` | `Parent-Child-Index` | Iterative broadcast self-join until every row reaches its root; cycle → `HierarchyError` | No keyed row-at-a-time reads in Spark |
| `Lev1-Lev&max_hier` arrays, `lev{i}=lev{i-1}` | `Parent-Child-Index` | Column-list comprehension sized by data max depth + coalesce chain | Dynamic width preserved without macro code generation |
| `PROC SUMMARY CLASS / TYPES`, `PROC MEANS NWAY` | all | `utils.summary.proc_summary` (one `groupBy().agg()` per type, `_TYPE_`/`_FREQ_`, SAS row order) | |
| SAS missing comparisons (`. < x`, `. <= x` true) | `monthly_regulatory_reporting` (MTG `LTV <= 0.80`), `claims_processing`, `daily_transaction_processing` (OVERDRAFT) | explicit `isNull()` / `utils.sasdates.le/lt` | Spark null comparisons are null (false) |
| SAS missing comparisons (`x > .`, `. <= d`, `. = .` true in SQL) | claims validation/adjudication, policy in-force, NEG_BAL, OPEN_DATE filter, bureau latest-score join | `utils.sasdates.lt/le/gt/ge`; `utils.sasdates.sql_join` (null-safe keys) for every SQL join / MERGE BY on data that can carry missing keys | Spark null comparisons are null (false) |
| `CLASS` without `MISSING`, formatted CLASS variables | PROC MEANS in policy_valuation (`$POLTYPE.`), credit_risk_scoring and load_customer_accounts (`$ACCTTYPE.`, `$REGION.`) | `utils.summary.class_groupby`: drop missing class rows, group on the formatted value (unmapped codes share the OTHER label `Unknown`), output the smallest raw code of each group | SAS groups CLASS by formatted value and drops missing; Spark would emit one row per raw code and a null group. Which raw value SAS stores for a multi-code group is not verified on SAS 9.4 (OpenSAS PROC MEANS is unreliable); the smallest is used for determinism |
| Orphan parent in `SET KEY=` walk | `Parent-Child-Index` | `HierarchyError` | SAS loops forever (failed KEY= keeps `parent`); fail loud instead |
| `hier $200` | `Parent-Child-Index` | no truncation (string column) | SAS silently truncates paths over 200 chars; estate depth is 5 |
| `%export_xlsx` in monthly reporting | `monthly_regulatory_reporting` | `jobs/reports/regulatory_report_export` (Phase 4) | Exports are Phase 4 scope |
| `%goto ABORT` on missing feed | daily txn, claims | `FeedMissing` exception (workflow task failure, Phase 5) | |

### Golden exceptions

- **GX-001** `REPORTS.LLP_COVERAGE.NPL_COVERAGE_PCT`: OpenSAS returns 0 when `calculated NPL_BALANCE` (a group summary) is used inside a CASE in a grouped query; `docker/sas/probe_calculated_aggregate.sas` reproduces it. SAS 9.4 resolves CALCULATED to the summary value, so the port computes `TOTAL_ALLOWANCE / NPL_BALANCE * 100` (CC 211.32, MTG 72.15 instead of 0). The harness checks that column against that formula applied to golden's own columns.
- **Insurance and Parent-Child-Index** have no SAS golden (OpenSAS cannot run them faithfully, see Phase 0). Expected outputs come from `migration/tests/reference/build_reference.py`, an independent plain-Python reimplementation, written to `/data/sas/golden/reference/` and labelled NOT SAS-generated.

## Phase 4 — reports and exports

| SAS construct | Where | PySpark redesign | Why |
|---|---|---|---|
| `%export_xlsx(data=, file=, sheet=)` → `PROC EXPORT DBMS=XLSX` | `monthly_regulatory_reporting` (3 sheets, one file), `customer_profitability` (`By_Segment`) | `utils.export.export_xlsx`: openpyxl on the driver; writing a sheet into an existing workbook replaces that sheet in place and keeps the rest; atomic save; sheet names match case-insensitively (Excel); character values are always stored as text (never formulas or error cells); NaN/inf → empty cell, booleans → 1/0, text over 32,767 characters raises; invalid sheet names (`[]:*?/\`, >31 chars, leading/trailing `'`, `History`) raise | Report tables are small; no Spark XLSX writer needed |
| SAS display formats (`dollar20.2`, `8.2`, `percent8.4`, `date9.`) | report tables | values written unformatted; the format becomes the Excel cell number format (`excel_number_format`). Delta keeps no display formats, so each job holds its SAS format map | PROC EXPORT XLSX writes values, not formatted text; the harness's SAS export CSVs hold the same raw values |
| PROC SQL `order by` row order | export sheets | explicit `orderBy` of the SAS ORDER BY keys before export | Delta has no physical row order |
| `PROC REPORT` / `TABULATE` / ODS | none in `Programs/` | report tables (Delta) + XLSX; dashboards can read the Delta tables | The estate has no PROC REPORT/TABULATE/ODS calls in its programs |
| `CUSTOMER_ID` on `CURATED.DAILY_TRANSACTIONS` | `customer_profitability` Step 2 | `with_customer_id`: null-safe left join to `ORA_DW.CUST_ACCOUNTS` when the column is absent (OVR-002) | PROC APPEND FORCE drops it (estate defect EX-003); the SAS harness applies the same derivation |
| `%nobs` in the completion `%put` | `customer_profitability` | `count()` logged | |
| PROC MEANS CLASS `CUSTOMER_SEGMENT`, `BRANCH_ID REGION_CODE` | `customer_profitability` | `class_groupby` on the raw values, missing classes dropped | The PROC SQL `max()` columns carry no format in the port; all estate codes are mapped and distinct in `$CUSTSEG.`/`$REGION.`, so formatted and raw grouping give the same groups |
| `mean(NET_PROFIT)=AVG_PROFIT_PER_CUSTOMER` | segment summary | `avg`, written with the `dollar18.2` cell format like the other sums | |

### Estate defects carried into the port

- **EX-002** The production `%export_xlsx` (`Macro/export_xlsx.sas`) declares only `DATA= PATH= REPLACE= LABEL=`, but every estate call passes `file=` and `sheet=`. SAS 9.4 rejects those calls ("keyword parameter FILE was not defined") and writes nothing; the container shim accepts them and writes `<file>_<sheet>.csv`. The port implements the evident intent: one workbook per FILE= with one sheet per call.
- **EX-003** `customer_profitability` Step 2 groups `CURATED.DAILY_TRANSACTIONS` by `CUSTOMER_ID`, a column PROC APPEND FORCE drops (see `docker/sas/env_overrides_extended.sas`, OVR-002). The port derives it the same way as the harness.

### Golden exceptions

- **GX-002** `REG_REPORT_yyyymm.xlsx[Delinquency]` row order: in a grouped query OpenSAS ignores `order by ..., case when calculated DELINQ_BUCKET = ... end` and leaves the buckets in text order (`1-29, 30-59, Current`); without GROUP BY it sorts correctly (`docker/sas/probe_calculated_orderby.sas`). The port follows SAS 9.4 (`Current, 1-29, ...`); `run_phase4` re-sorts the golden rows that way and compares every value unchanged. `REPORTS.DELINQUENCY_AGING` was keyed in Phase 3, so its values were unaffected.
- **GX-001** also applies to the `LLP_Coverage` sheet.
- **customer_profitability** has no SAS golden: OpenSAS collapses Step 1's GROUP BY to one row and PROC MEANS fails with a duplicate column. Expected outputs come from `build_reference.profitability()` (plain Python over the SAS golden banking tables), labelled not SAS-generated.
- **Export golden**: `/data/sas/golden/exports/` holds the SAS harness's own export files (shim CSV per sheet), recorded by `python -m migration.scripts.golden_exports` with SHA-256s.

## Phase 5 — orchestration and cutover

| SAS construct | Where | PySpark redesign | Why |
|---|---|---|---|
| `BatchJobs/run_daily_banking.sas`, `run_daily_insurance.sas` (`%run_step` + `%include`) | batch | `migration/workflows`: task graphs (`tasks.py`), local runner (`python -m migration.workflows <workflow>`), Databricks Asset Bundle (`databricks.yml`, generated by `bundle.py`, one task per step via `task_entry.py`) | Same steps and order; each step is one job call |
| Control-M `BANK_MASTER` 05:45 / `INS_MASTER` 07:00 | scheduler | Databricks job schedules (Quartz cron), `max_concurrent_runs: 1` | |
| `&SYSCC > 4` after `%include`; `ABORT_ON_ERR=Y` → `_batch_abort` | `%run_step` | the job raises; the runner stops (Databricks: `depends_on` ALL_SUCCESS). `abort_on_err=False` runs the remaining steps, as SAS does | |
| `%sendmail(&EMAIL_ONCALL, BATCH FAILURE: ...)` | on abort | `send_alert(email_oncall, CRITICAL)` with the same subject; Databricks: job `on_failure` email + SNS webhook | A failing alert transport is logged and never masks the step result |
| `%sendmail(&EMAIL_DL, Batch ...: p pass / f fail of n steps)` | banking only | runner summary alert; Databricks: `batch_summary` task with `run_if: ALL_DONE` | Insurance has no summary mail in SAS, so none here |
| `WORK.BATCH_CONTROL` → `PROC APPEND ARCHIVE.BATCH_HISTORY` at the end | both | one row per step appended to `ARCHIVE.BATCH_HISTORY` when the step ends; same columns plus `ATTEMPTS` | Rows survive a crash mid-batch |
| `restart_from=n` | both | `--restart-from n` (earlier steps skipped, no row) | |
| Rerun duplicates every `PROC APPEND` (Phase 3 N2) | all appending jobs | rerun guard: a step that already PASSED for the same workflow and run date (BATCH_ID prefix `BANK_yyyymmdd_`) is SKIPPED with a control row, unless `--force`. After a failure, a plain rerun resumes at the failed step | Prevents double appends; `--force` restores SAS behaviour |
| (no SAS equivalent) | all steps | transient errors (e.g. JDBC connection resets) are retried `max_retries=2` times inside the step (local runner and `task_entry.py`); missing feeds, parameter errors and other deterministic errors fail at once. The Databricks tasks have `max_retries: 0`, because a platform retry cannot tell the two apart | One control row per step, with `ATTEMPTS` |
| A failed step leaves its earlier `PROC APPEND`s in place | all steps | atomic steps: each task declares its Delta `outputs`; a failed attempt restores them to their pre-attempt versions (Delta `RESTORE`, or drop if the attempt created the table), so neither a retry nor a rerun duplicates rows | SAS would duplicate them on rerun |
| `%sendmail` inside a program (SIU alert, account-exception alert) | claims_processing, load_customer_accounts | `notify(settings.email_oncall, ...)`: same recipient as SAS (`&EMAIL_ONCALL`); a transport failure is logged at ERROR and returned in the step stats (`alert_sent`), and does not fail the step | The data is already written; failing would trigger a retry of a finished step |
| Databricks: a failed banking batch must still alert | bundle | the failing task sends the on-call `BATCH FAILURE` alert and exits 1; `batch_summary` (run_if ALL_DONE) sends the DL summary from the latest control row per step and exits 1 when any step failed or, with no failure, a step wrote no control row (task crashed or was cancelled; the subject adds `; k step(s) did not report`), so the run ends Failed and the job `on_failure` notifications fire | |
| In-job alerts sent during a failed attempt | claims_processing SIU, load_customer_accounts exceptions | not recalled when the attempt's tables are rolled back, so a transient retry re-sends them (at most `max_retries` extra) | SAS re-sends on every rerun too; a duplicate alert is preferred over a missed one |
| SNS topics in PROD | bundle | `ALERT_TOPIC_ONCALL`/`_DL`/`_ARN` come from required bundle variables in the job cluster environment | |
| `%let CURR_DT = &run_date` before each `%include` | both | each step gets settings with `business_date = run date` | |
| `customer_profitability.sas`, `Parent-Child-Index.sas` (not in `BatchJobs/`) | reports | `monthly_reports` workflow, 2nd of the month 09:00 | The estate runs them ad hoc |

Bundle limit: the generated job encodes `ABORT_ON_ERR=Y` (the estate setting) as `depends_on` ALL_SUCCESS; `ABORT_ON_ERR=N` is supported by the local runner only. `--force` reruns append again, as SAS does.
