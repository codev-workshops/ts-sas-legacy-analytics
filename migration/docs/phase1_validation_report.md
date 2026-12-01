# Phase 1 validation report (independent testing sub-agent)

Branch under test: `devin/1796102024-pyspark-phase1` at `bc6b8d3` ("Phase 1: config/settings,
JDBC+Delta sources, format lookups, SAS format probe"), on top of Phase 0 `8f4eaa8`.
Working tree clean before and after (`git status --short` empty except this report).
Interpreter: `~/venvs/pyspark/bin/python`. All independent checks were done with scratch
scripts under `/tmp/p1v_*`. They do not import `migration/utils/formats.py` to work out
expected values.

## Summary

| # | Criterion | Result | Checks |
|---|-----------|--------|--------|
| 1 | Format mappings (CSV, Delta, probe, `when()` + join) | **PASS** | 7 / 7 |
| 2 | Formats on golden columns and `dollar()` / `w_d()` / `date9()` messages | **PASS** | 5 / 5 |
| 3 | Source reachability, counts, types, drivers, prod JDBC | **PASS** | 6 / 6 |
| 4 | Settings vs `autoexec.sas` / `autoexec_local.sas` | **PASS** (1 note) | 4 / 4 |
| 5 | Phase 0 D1: volatile columns out of sha256, Docker rerun reproduces | **PASS** | 2 / 2 |
| 6 | `pytest -q migration/tests`, test-vacuity review | **PASS** (notes) | 2 / 2 |
| | **Total** | | **26 passed, 0 failed** |

## 1. Format mappings: PASS

| Check | Result | Evidence |
|-------|--------|----------|
| 1.1 Independent parse of `Formats/banking_formats.sas` + `Formats/insurance_formats.sas` equals `migration/lookups/sas_formats.csv` | PASS | `/tmp/p1v_fmt_indep.py` is a separate parser for VALUE statements: quoted keys, lists, `n-m`, `<` exclusions on both ends, LOW/HIGH, OTHER. It produced 129 CNTLOUT rows / 14 formats (BANKING 79 rows / 9 formats, INSURANCE 50 / 5). The set comparison with `sas_formats.csv` gave 0 missing and 0 extra. Every OTHER row (`HLO=O`), LOW/HIGH (`HLO` L/H) and `SEXCL`/`EEXCL` flag matches. |
| 1.2 Delta `BANKING.FORMATS` (`/data/sas/lakehouse/formats/banking/formats`) | PASS | 79 rows, columns `LIBRARY FMTNAME TYPE START END SEXCL EEXCL HLO LABEL`; missing `[]`, extra `[]`. `FormatCatalog.from_table` built from the Delta table lists the 9 banking formats. |
| 1.3 Delta `INSURANCE.FORMATS` | PASS | 50 rows; missing `[]`, extra `[]`; 5 formats. |
| 1.4 Probe inputs and coverage | PASS | `golden/formats__probe.csv` has 357 vectors, and their inputs equal `Data/csv/format_probe/VECTORS.csv` after numeric normalisation (0 mismatches). Every discrete key, every range endpoint and a missing value is present for every one of the 14 formats (coverage gaps `[]`). The probe also covers `DOLLAR18.2`, `5.1`, `4.` and `DATE9.`. |
| 1.5 `FormatCatalog` `when()` path vs SAS golden | PASS | Ran on all 357 vectors with `PYTHONPATH` set so Spark workers can import `migration`. 348 match exactly. The other 9 are the declared DELQBKT vectors (VEC_ID 90, 91, 93, 94, 101, 106, 111, 116, 121) and nothing else differs. |
| 1.6 `FormatCatalog` broadcast-join path vs SAS golden | PASS | 198 character-format vectors across all 9 `$` formats: 0 differences. This includes trailing blanks, wrong case, missing values and OTHER. |
| 1.7 Independent evaluator vs SAS golden | PASS | My own evaluator, with SAS 9.4 BEST. for unmatched values, differs from the golden on exactly the same 9 vectors and agrees on the other 348. |

### Verdict on the declared OpenSAS / SAS 9.4 DELQBKT divergence: ACCEPTED (non-blocking)

- **What happens:** for a numeric VALUE format with no OTHER, OpenSAS prints an unmatched
  value rounded to an integer: `29.5 -> "30"`, `-0.01 -> "0"`. The port prints the value
  itself: `"29.5"`, `"-0.01"`.
- **Root cause, confirmed in the OpenSAS source:** `/home/ubuntu/work/opensas/src/format.zig:1925`
  renders an unmatched numeric with
  `renderNum(..., userFmtDefaultWidth(...), spec.d /*0*/, ...)`. That is `w.0`, not BESTw., so
  the fraction is rounded away. SAS 9.4 documents BESTw. for unmatched values. This is an
  OpenSAS defect, not a porting error. It should be filed against OpenSAS, because the
  house rule says silent wrong output is the worst failure class.
- **Impact on the estate: none today.**
  - `ORA_DW.LOAN_DETAILS.DAYS_PAST_DUE` has 42 distinct values and 0 fractional ones.
  - `curated__risk_scores.MAX_DAYS_PAST_DUE_EVER` has 0 fractional values.
  - DELQBKT has no OTHER, so integer inputs that miss a range print the same way in both
    implementations.
- **Caveat 1:** there is no SAS 9.4 runtime here, so the "expected SAS 9.4" strings (and
  `test_opensas_divergences_follow_sas94_best`) rest on the documentation, not on an
  execution.
- **Caveat 2:** `migration/utils/formats.py:161` `best()` ignores width. SAS BEST9. would
  print `0.123456789` as `0.1234568` and switch to E-notation for large values; the port
  does neither. No estate column reaches this today: every numeric-format column audited in
  section 2 either has no fractional values or is fully covered by LOW-HIGH ranges.
- **Recommendation for Phase 2:** keep the `best()` fallback, but add a data-quality
  assertion that DELQBKT inputs are integral, so the gap fails loudly instead of silently.

## 2. Formatted columns and message helpers: PASS

Script: `/tmp/p1v_golden_fmt.py`; output: `/tmp/p1v_golden_fmt.out`.

| Check | Result | Evidence |
|-------|--------|----------|
| 2.1 Formats applied to every matching golden or source column | PASS | 37 column/format pairs. They cover `$ACCTTYPE`, `$ACCTSTAT`, `RISKRATE`, `$CUSTSEG`, `$REGION`, `$TXNCAT`, `DELQBKT`, `BALRANGE`, `$LNPURP`, `$POLTYPE`, `$RISKCAT`, `$CLMSTAT`, `$COVTYPE` and `LOSSRANGE`. Sources: `stg_bank__cust_accounts_daily`, `stg_bank__acct_exceptions`, `curated__daily_transactions`, `curated__txn_anomalies`, `curated__risk_scores`, `reports__delinquency_aging`, `reports__monthly_rwa`, `reports__llp_coverage`, plus the source tables. Every distinct value: `FormatCatalog` label equals the independent evaluator label (0 mismatches). For every `$` format the `when()` output equals the join output (`exceptAll` both ways). |
| 2.2 Known codes map to a non-OTHER label | PASS | The only values that fall to OTHER or the raw fallback are genuinely unknown or missing: `TXN_FEED_20240131.TRANSACTION_TYPE` `MISC` and `XFR` (1 row each, feed rejects); `POLICIES.RISK_CATEGORY` `XX` (18); `CLAIMS_FEED_20240131.COVERAGE_CODE` `OTHR` (6); missing `RISK_RATING` (16 / 17 / 10 rows), which prints `.`. Every code used by the curated and report outputs has a real label. |
| 2.3 Golden label column `reports__delinquency_aging.DELINQ_BUCKET` reproduced | PASS | Rebuilt from golden accounts plus `LOAN_DETAILS`, using `DELQBKT` with the ` Days` suffix removed and `Unknown` for a missing DPD. Result: 70 of 70 (ACCOUNT_TYPE, REGION_CODE, bucket) groups, with N_ACCOUNTS, TOTAL_BALANCE and TOTAL_PAST_DUE equal; 0 mismatches. Buckets: `Current, 1-29, 30-59, 60-89, 90-119, 120-179, 180+`. |
| 2.4 `dollar()` / `w_d()` vs OpenSAS on the account exception messages | PASS | `/tmp/golden_rerun2/p1v/msgs.sas` was run in the SAS container (rc 0, no ERROR or WARNING). It builds the exact `load_customer_accounts.sas` strings, `catx(' ','Negative balance',put(CURRENT_BALANCE,dollar18.2),...)` and `put(UTILIZATION_PCT,5.1)`, for all 466 accounts (7 negative balances, 121 with utilisation). PySpark `concat_ws` with `dollar(...,2)` and `w_d(...,1)` gives 0 mismatches for both strings. |
| 2.5 `dollar()` / `date9()` vs OpenSAS on the transaction rejection messages | PASS | 19,525 rows (feed plus curated history; 1,129 negative amounts; 92 distinct dates). `dollar18.2` and `date9.` strings: 0 mismatches. |

## 3. Source reachability: PASS

| Check | Result | Evidence |
|-------|--------|----------|
| 3.1 `migration/scripts/load_sources.py` | PASS | `load_sources: 14/14 tables reachable with matching counts`, exit 0 (`/tmp/p1v_load.log`). |
| 3.2 Independent JDBC / Delta read vs `Data/csv` | PASS | `/tmp/p1v_sources.py` reads the tables with its own JDBC and Delta readers. Expected types come from the SAS loader's INPUT statements: `DATE9.` → `DateType`, other numerics → `double`, `$` → string. All 14 tables have equal counts, `values_equal: true`, 0 type mismatches, 0 extra columns and no value longer than its SAS `$w`. Row counts: CURATED.DAILY_TRANSACTIONS 18,293; ORA_DW.BUREAU_SCORES 500; COLLATERAL 114; CUST_ACCOUNTS 487; CUST_DEMOGRAPHICS 250; LOAN_DETAILS 248; PAYMENT_HISTORY 248; RAW_BANK.DAILY_RATES 455; TXN_FEED_20240131 622; RAW_INS.CLAIMS 227; CLAIMS_FEED_20240131 78; POLICIES 325; PREMIUMS 847; TERA_DW.FRAUD_INDICATORS 45. |
| 3.3 Physical warehouse types | PASS | Oracle `DW_BANKING` uses only `BINARY_DOUBLE`, `DATE` and `VARCHAR2`. The Postgres stand-in uses `double precision`, `date` and `text`. `oracle.jdbc.mapDateToTimestamp=false` makes Oracle DATE come back as `DateType`. |
| 3.4 JDBC drivers, including Teradata | PASS | `com.teradata.jdbc.TeraDriver` (`terajdbc-20.00.00.34.jar`), `oracle.jdbc.OracleDriver` (`ojdbc11-23.5.0.24.07.jar`) and `org.postgresql.Driver` (`postgresql-42.7.4.jar`) all load in the Spark JVM. |
| 3.5 Referenced tables with no source | PASS (judged) | `ORA_DW.COST_OF_FUNDS` and `TERA_DW.ACTUARIAL_TABLES` appear only in program header comments. No `set` / `from` / `merge` reads them, and the SAS harness runs without them. Not seeding them is correct; Phase 2 must fail loudly if a program starts reading them. No program writes to `RAW*`, `ORA_DW` or `TERA_DW` (grep of `Programs/`, `Macro/`). |
| 3.6 Production JDBC vs `Config/autoexec.sas` | PASS | `/tmp/p1v_settings.py` takes its expected values from the autoexec text. ORA_DW: `path="FINPROD"` → `jdbc:oracle:thin:@FINPROD`; `schema=DW_BANKING`; `readbuff=5000` → fetchsize; `insertbuff=2000` → batchsize; `access=readonly` → read_only. TERA_DW: `server="tdprod.internal.corp" database="ANALYTICS"` → `jdbc:teradata://tdprod.internal.corp/DATABASE=ANALYTICS`, driver `TeraDriver`, read-only. PROD credentials come only from `ORA_UID`/`ORA_PWD` and `TERA_UID`/`TERA_PWD`, with no defaults. |

## 4. Settings: PASS

Script: `/tmp/p1v_settings.py`; output: `/tmp/p1v_settings.out`. 125 assertions OK.

| Check | Result | Evidence |
|-------|--------|----------|
| 4.1 All 14 PROD LIBNAMEs: location and read-only flag | PASS | Librefs are identical. Each path library's location equals its `/data/sas/...` suffix. Read-only set `{RAW, RAW_BANK, RAW_INS, ORA_DW, TERA_DW}` equals the `access=readonly` set. |
| 4.2 Macro variables, PROD and LOCAL | PASS | `ENVIRONMENT`, `BASE_PATH`, `LOG_PATH`, `REPORT_PATH`, `ARCHIVE_PATH`, `EMAIL_DL`, `EMAIL_ONCALL`, `MAX_OBS_WARN` and `ABORT_ON_ERR` all match. LOCAL defaults reproduce the pinned `CURR_DT=31JAN2024`, `CURR_YM=202401`, `PREV_YM=202401` (pinned to the seed month, as in `autoexec_local.sas`) and `FY_START=01JAN2024`. The PROD default business date is `today()`. |
| 4.3 PROD month arithmetic | PASS | `CURR_DT`, `CURR_YM`, `PREV_YM` (= `intnx(month,d,-1)`) and `FY_START` (= `intnx(year,d,0,B)`) were checked for 31JAN2024, 01JAN2024, 15MAR2024, 31DEC2023, 29FEB2024, 15JAN2025 and 01JAN2000. The January cases roll back to `YYYY-1` / `12`. |
| 4.4 LOCAL libraries | PASS (note) | All 14 local librefs are assigned. ORA_DW and TERA_DW map to the Oracle Free and Postgres JDBC stand-ins rather than BASE directories; that is the intended Phase 1 design. **Note:** `autoexec_local.sas` does not mark RAW/RAW_BANK/RAW_INS/ORA_DW/TERA_DW read-only, but the port does. This is deliberately stricter and matches the production contract. No program writes to those librefs, and only the seed loader bypasses the flag (`allow_read_only=True`). Non-blocking. |

The options that matter for migration are identical in both autoexecs:
`fmtsearch=(BANKING INSURANCE COMMON WORK LIBRARY)`, `yearcutoff=1920`, `validvarname=v7`.
No format name repeats across catalogs, so the fmtsearch order cannot change a lookup.

## 5. Phase 0 D1: golden reproducibility: PASS

| Check | Result | Evidence |
|-------|--------|----------|
| 5.1 Volatile columns excluded from sha256 | PASS | In `migration/tests/golden_spec/golden_spec.json`, `volatile_columns` is `['SCORE_TIMESTAMP']` for `curated__risk_scores` and `['LOAD_TIMESTAMP']` for both `stg_bank__*` datasets; every other dataset has none. `golden_baseline.py:26` `VOLATILE_COLUMNS = {"LOAD_TIMESTAMP","SCORE_TIMESTAMP"}` and `:40` drops them before hashing. I recomputed the hash independently (`/tmp/p1v_sha.py`): the spec sha256 is reproduced for all 11 datasets in `/data/sas/golden`. |
| 5.2 Docker harness rerun into `/tmp/golden_rerun2` | PASS | `run-banking` pipeline rc 0, and the row counts match `docker/expected/row_counts.csv` (466 / 32 / 18,903 / 46 / 236 / 59 / 70 / 6). The format probe was re-exported: exit 0 and byte-identical. Volatile-excluded sha256 equals the spec for 11 of 11 datasets. 9 files are byte-identical. `curated__risk_scores` and `stg_bank__cust_accounts_daily` differ only in `SCORE_TIMESTAMP` / `LOAD_TIMESTAMP` (row-aligned diff, `/tmp/p1v_coldiff.py`). Side note: the probe command warns that `SAS_GOLDEN_ROOT` is undefined, but this is harmless and the output is correct. |

## 6. Tests: PASS

| Check | Result | Evidence |
|-------|--------|----------|
| 6.1 `~/venvs/pyspark/bin/python -m pytest -q migration/tests` | PASS | `40 passed in 52.37s`: 40 collected, 0 skipped, 0 xfail (`/tmp/p1v_pytest.log`). |
| 6.2 Vacuity review | PASS (notes) | No assertion is trivially true. Every test compares against an external artefact (SAS golden probe, autoexec text, seed CSV) or checks that writes raise. The notes below are non-blocking. |

Notes on 6.2:

- **(a) Skips can hide missing data.** The golden-dependent tests `skip`, rather than fail,
  when `/data/sas/golden` or `formats__probe.csv` is missing. A CI run without the harness
  would go green silently. Consider failing instead.
- **(b) The join-path test is narrow.** `test_join_path_equals_when_path` covers 4 of the 9
  `$` formats with 8 hand-picked values. My independent run covered all 9 formats on 198
  probe vectors plus every golden column.
- **(c) The source tests are not independent.** `test_values_match_seed_csv` and
  `test_reachable_with_sas_types` take their expectations from the port's own
  `read_sas_csv` / `schema_for`. My independent loader-derived check (3.2) closes that gap.
- **(d) The divergence test is self-referential.** `test_opensas_divergences_follow_sas94_best`
  pins the port's own SAS 9.4 BEST. assumption; see the caveats in section 1.
- **(e) Settings tests leave things out.** They do not check library locations or the PROD
  JDBC URLs; 4.1 and 3.6 above cover those.

## Discrepancies

1. **DELQBKT fractional unmatched values (9 probe vectors):** an OpenSAS defect at
   `opensas/src/format.zig:1925`. The port follows SAS 9.4. Accepted; no estate impact.
2. **`best()` ignores BESTw. width** (`migration/utils/formats.py:161`). No impact on current
   data. Phase 2 should add a guard.
3. **Local SAS librefs are writable, while the port's RAW / warehouse librefs are
   read-only.** The port is intentionally stricter and no program writes to them.
4. **Golden tests skip instead of failing when the golden data is missing.** This is
   hardening for CI.

None of these blocks Phase 1.

SIGN-OFF: YES
