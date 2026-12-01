# Phase 4 validation report (independent testing sub-agent, attempt 4)

I checked branch `devin/1796115041-pyspark-phase4` at HEAD `0cf0d34` ("Phase 4: export_xlsx types every str cell as text (D-9), NaN/bool/long-text/sheet-name hardening"). The stack under it is `1d2b27c` (D-2 fix), `3582d99` (D-1 fix), `f2249e0` (the Phase 4 jobs), then Phase 3 (`f870a0e`). This report replaces the attempt-3 report, which ended `SIGN-OFF: NO` because of D-9. I re-ran every check from scratch on the current HEAD.

**Result: 27 checks passed, 0 failed. SIGN-OFF: YES.**

- **D-9 is fixed.** Text equal to an Excel error code (`#N/A`, `#DIV/0!`, `#VALUE!`, `#REF!`, `#NAME?`, `#NUM!`, `#NULL!`) is now stored as text, in data rows and in the header. This holds on the Spark path and on the pandas object/category paths, and still holds after later saves to the same workbook.
- **D-10 is fixed.** The export time is linear again: 4,000 rows take 0.84 s and 32,000 rows take 7.58 s, a ratio of 9.0 for 8× the rows.
- **The non-blocking items are addressed:**
  - D-7: NaN and ±inf become a truly empty cell; no `<c>` or `<v/>` element is written.
  - Booleans are written as 1/0.
  - D-12: text over 32,767 characters raises an error.
  - D-6: sheet names with a leading or trailing `'`, and `History` in any case, raise an error. The module imports without Spark. The RWA ordering has a comment, and the docs are updated.
- **No regressions.** D-1 passes 41 of 41 probes plus 4 new ones. D-2 passes. The job outputs, the workbooks, `pytest` and `run_phase3` all match attempt 3.
- **New non-blocking findings:**
  - D-13: a pandas *object* column that holds `numpy.datetime64[ns]` values is now written as an integer (nanoseconds). Before, this raised an error.
  - D-14: a column *name* longer than 32,767 characters is still cut silently.
  - Neither case can arise in either Phase 4 job, because both pass Spark DataFrames.

Since attempt 3, only these files changed (`git diff 1d2b27c HEAD --stat`): `migration/utils/export.py`, `migration/jobs/reports/regulatory_report_export.py` (the lazy bucket rank and a comment), `migration/tests/test_reports_phase4.py` and `migration/docs/migration_decisions.md`. `customer_profitability.py`, `migration/tests/reference/` and `migration/scripts/` are unchanged since `f2249e0`. I still re-ran all the job checks.

Where things ran:

- **Scratch area:** `/tmp/qa4d`. Lakehouses: `lh` (run_phase4), `rrlh` (rerun, a copy of `lh`), `probe_lh` (job probes), `ptlh` (pytest) and `p3lh` (run_phase3). Nothing pointed at `/data/sas/lakehouse`.
- **OpenSAS:** probes ran against a copy of `/data/sas` (`/tmp/qa4d/sascopy`), with the probe files in `/tmp/qa4d/sasdbg`.
- **Nothing written under `/data/sas`:** `find /data/sas -newer /tmp/qa4d/START` returns nothing.
- **Repository:** this report is the only file I wrote in the repo. I made no commits or pushes and did not stop any container.

My scripts are in `/tmp/qa4d`:

| Script | What it does |
|---|---|
| `recompute.py` | pandas recomputation; imports no migration code |
| `dump_port.py` | dumps the port's Delta output for comparison |
| `check_xlsx.py` | openpyxl workbook check; imports no migration code |
| `export_probes.py` | D-1 probes |
| `export_probes2.py` | D-2 probes |
| `export_probes3.py` | attempt-3 value-type probes |
| `export_probes4.py` | new strict value-fidelity probes for D-9, D-10, D-7, D-12, D-6 and the new hunts |
| `probes.py` | job edge cases; the expected values are my own, from SAS semantics |
| `rerun.py` | rerun behaviour |

## Result table

| # | Criterion / check | Result | Evidence |
|---|---|---|---|
| 1.1 | `run_phase4` harness | PASS | `LAKEHOUSE_ROOT=/tmp/qa4d/lh ... run_phase4 --json /tmp/qa4d/p4.json` exits 0 and reports 8 of 8 PASS: CUSTOMER_PNL 243 rows, SEGMENT 6, BRANCH 156, the REG sheet list, RWA, Delinquency (+GX-002), LLP_Coverage (+GX-001) and By_Segment. Every check has `order_matches: true` and no mismatches. |
| 1.2 | My pandas recomputation vs the reference CSVs | PASS | `recompute.py` works from the golden `stg_bank__cust_accounts_daily`, `curated__daily_transactions` and `curated__risk_scores` CSVs plus `Data/csv/oracle_dw/CUST_ACCOUNTS.csv`. Max absolute error: customer_pnl 2.33e-10, segment 3.73e-9, branch 1.82e-12. Column order and row order are identical. Tiers: Unprofitable 168, Marginal 35, Highly Profitable 21, Profitable 19. Missing values: ROA 1, TOTAL_ECL 66, FEE_INCOME 19. |
| 1.3 | My recomputation vs the port's Delta tables | PASS | 243, 6 and 156 rows all agree. Max absolute error is 3.4e-7, on dollar values in the thousands; it comes from the CSV text precision of the golden inputs. The schema dump shows the column order and types follow the PDV and PROC MEANS naming. |
| 1.4 | Line-by-line review against `customer_profitability.sas` | PASS (port) | The job is unchanged since `f2249e0` (`git diff f2249e0 HEAD -- migration/jobs/reports/customer_profitability.py` is empty), and the semantic job probes still pass (row 4.1). See [1.4 review points](#14-review-points). The reference implementation still has the latent gaps in D-8. |
| 2.1 | REG_REPORT_202401.xlsx sheet names and order | PASS | `['RWA','Delinquency','LLP_Coverage']`, the call order in `monthly_regulatory_reporting.sas:146,152,158`. |
| 2.2 | RWA sheet | PASS | 59 rows. The header equals the golden header, and the rows are in raw golden order. Max relative error 3e-16; no empty cells. |
| 2.3 | Delinquency sheet | PASS (GX-002) | 70 rows, max relative error 3.1e-16. Every value matches. The rows are in SAS 9.4 CASE-rank order, which is not the raw OpenSAS order (row 3.1). The lazy `_bucket()` rank gives the same order as before. |
| 2.4 | LLP_Coverage sheet | PASS (GX-001) | 6 rows, max relative error 2.4e-11. If I drop the GX-001 substitution, exactly 2 cells differ: `NPL_COVERAGE_PCT` is 211.319 (CC) and 72.147 (MTG) in the port, and 0 in the golden. |
| 2.5 | PROFITABILITY_202401.xlsx [By_Segment] vs the reference | PASS | The workbook has one sheet, `By_Segment`. 6 rows, max relative error 3.8e-11. |
| 2.6 | Number formats | PASS | `dollar20.2` and `dollar18.2` become `"$"#,##0.00` on every money column. The two coverage `8.2` columns become `0.00`. Codes and counts stay `General`, and header cells stay `General`. The format keys match case-insensitively. D-11 (DATETIME formats) is unchanged and is not used by either job. |
| 2.7 | Missing values become empty cells | PASS | The real workbooks have 0 empty cells, which matches the golden. Probes: Spark null (string, double, int, decimal, date, timestamp, boolean), pandas None, NaN, float32 NaN and NaT, and a blank string all read back as empty. NaN and ±inf now produce no `<c>` element at all (D-7). |
| 2.8 | Rerun behaviour | PASS | `rerun.py`: REG ends as `['RWA','Delinquency','LLP_Coverage','Notes']`. The foreign `Notes` sheet is kept, and the RWA row count is still 59. A case-variant `DELINQUENCY` sheet with stale content is replaced at the same index (70 rows, `A1 = REPORT_MONTH`). After two runs the Delta row counts are 243, 6 and 156, so nothing is appended twice. `REPORT_MONTH` is the text `'202401'`. |
| 2.9 | Provenance of the export golden | PASS | The SHA-256 of all 3 files in `/data/sas/golden/exports/` matches `manifest.json`, and `cmp` shows they equal the SAS harness files in `/data/sas/reports/output/`. |
| 2.10 | D-2 regression: text starting with `=` stays text | PASS | `export_probes2.py`: `=1+1` and `=SUM(B2:B9)` are type `s`. `export_probes3.py` (32 of 32 pass) and `export_probes4.py` check `=`, `==`, ` =1+1`, `a=b` and `=HYPERLINK(...)`. None produces an `<f>` element, including after 3 saves to the same workbook. |
| 2.11 | D-9 fix: error-code text stays text | PASS | `export_probes4.py`, Spark path: all 7 `ERROR_CODES`, plus `#n/a`, `#N/A ` and `#GETTING_DATA`, are type `s` (`inlineStr`). The sheet XML has no `t="e"`. `pd.read_excel(keep_default_na=False)` returns the 7 codes as text. The header `#N/A`/`=A1` is text. On the pandas path, object and category columns of error codes are text. A sheet holding `#N/A` text keeps it as text after two later sheet writes (including a case-variant replace). The new unit test covers the 7 codes and pandas read-back. |
| 2.12 | D-10 fix: linear export time | PASS | The per-row `ws[ws.max_row]` scan is gone (`export.py:89-93` indexes `ws.cell(i, j)`). 10 text columns: 4,000 rows 0.84 s, 16,000 rows 3.64 s, 32,000 rows 7.58 s. At attempt 3, 8,000 rows took 31.19 s. The last row of the 32k file is correct. |
| 2.13 | Other value types | PASS (notes D-13, D-14) | Booleans (Spark and numpy) become numeric 1/0, null boolean becomes empty, and there is no `t="b"`. Spark int, long, double and `-0.0` are numeric. `decimal(30,12)` is written as a double (the same as a SAS numeric). `2**53+1` becomes 9007199254740992 (the same as SAS). Spark date and timestamp round-trip exactly (microseconds; 1960-01-01; 1900-03-01). pandas `datetime64` with NaT and object `date` values are correct. Text of 32,768 characters raises ValueError, leaves no file and leaves an existing workbook byte-identical; 32,767 characters is accepted. These fail loudly: array, struct (even one with a field named `item`), binary, `pd.NA` (string/Int64/boolean) and control characters. `Decimal('NaN')` becomes empty. Two gaps are latent and cannot arise in either job: an object column holding `np.datetime64[ns]` is written as an integer (D-13), and a header over 32,767 characters is cut silently (D-14). |
| 2.14 | Cell types in the real workbooks | PASS | In both workbooks, every header cell and every value of `REPORT_MONTH`, `ACCOUNT_TYPE`, `CUSTOMER_SEGMENT`, `REGION_CODE` and `DELINQ_BUCKET` is type `s`. All measures are type `n`. Across all sheet XML: 0 `t="e"`, 0 `<f>`, 0 `<v/>`, 0 `t="b"`. |
| 3.1 | GX-002 (I ran the probe under OpenSAS myself) | PASS (confirmed OpenSAS defect) | See [3.1 detail](#31-gx-002-probe-output) below. |
| 3.2 | EX-002 (I read the macros and the call sites) | PASS (confirmed estate defect) | `Macro/export_xlsx.sas:47` (`%macro export_xlsx`) declares only `DATA= PATH= REPLACE=N LABEL=N` and forwards `data, path, dbms=xlsx, replace, label` to `%export_dbms` (`Macro/export_dbms.sas:306`). Neither has FILE or SHEET. All 4 estate calls pass `file=` and `sheet=`: `monthly_regulatory_reporting.sas:146,152,158` and `customer_profitability.sas:159`. SAS 9.4 therefore stops with "keyword parameter FILE was not defined". `docker/shims/export_xlsx.sas:1` declares `data=, path=, file=, sheet=, replace=Y` and writes one CSV for each sheet. The port's one workbook with one sheet per call is the evident intent. |
| 3.3 | Documentation accuracy | PASS | `migration_decisions.md:111` (the export row) now lists case-insensitive sheet names, text typing for character values, NaN/inf → empty, booleans → 1/0, the 32,767-character raise and the sheet-name rules. All of these match what I observed in rows 2.11–2.13 and 4.3. The `export.py` module docstring says the same. The EX-002 (`:122`), EX-003/OVR-002 (`:115,123`), GX-001 and GX-002 (`:127`) entries are accurate. |
| 4.1 | Edge probes on the Phase 4 jobs | PASS | `probes.py`: 64 of 64 pass. Coverage: missing FEE and ECL rows; zero, negative and missing TOTAL_RELATIONSHIP; the tier boundaries 500, 499.999999999, 100, 99.999999999, 0 and −1e-9; missing CUSTOMER_ID and ACCOUNT_ID keys; no score on or before month end, with and without rows that have a missing SCORE_DATE; duplicate latest-date scores; missing or blank segment, branch and region classes; the `if a` drop; month-boundary, leap-year and 31-day month ends; an invalid `report_month` raises; the OVR-002 join with an unmatched account and a missing ACCOUNT_ID; XLSX nulls, NaN, formats, invalid sheet names and in-place rerun. The 2 sheet-name probes that were informational in attempt 3 (`'quoted'`, `History`) are now rejected. |
| 4.2 | D-1 regression: case-insensitive sheet replacement | PASS | `export_probes.py`: 41 of 41 pass. Checks: same-index replace under the new spelling; no stale sheet and no `…1` sheet; `replace=False` raises FileExistsError and leaves the file byte-identical; the ValueError guard; Unicode case folding. `export_probes4.py`: `Second` then `SECOND` gives `['First','SECOND']`; `replace=False` with `second` raises FileExistsError; a same-name replace works. |
| 4.3 | Sheet-name validation (D-6) | PASS | These raise ValueError and write no file: an empty name, 32 characters, names containing `[ ] : * ? / \`, `'q`, `q'`, `'q'`, and `History`/`HISTORY`/`history`. These are accepted: 31 characters, `q'q`, `History1`, `My History`, `RWA` and `Ünï`. |
| 5.1 | `pytest -q migration/tests` | PASS | `129 passed, 1 skipped in 143.29s` (the skip is the opt-in `PHASE3_GOLDEN` harness test), run against `/tmp/qa4d/ptlh` after seeding it with `load_sources.py --only RAW_BANK,RAW_INS,CURATED` (7/7 tables, exit 0). All 20 tests in `test_reports_phase4.py` pass, including the new `test_export_xlsx_value_types_and_limits` and `test_regulatory_export_imports_without_spark`. |
| 5.2 | `run_phase3` regression | PASS | `LAKEHOUSE_ROOT=/tmp/qa4d/p3lh ... run_phase3 --json /tmp/qa4d/p3.json`: exit 0, 28 PASS, 0 FAIL. |
| 6 | Estate untouched | PASS | `git diff origin/main --stat -- Programs Macro BatchJobs Formats Config Data` shows only 7 added seed/probe data files under `Data/`, all from Phase 0/1 (unchanged since attempt 1). No file under `Programs/`, `Macro/`, `BatchJobs/`, `Formats/` or `Config/` is changed. Outside `migration/`, Phase 4 (`git diff f870a0e HEAD --stat`) touches only `docker/README.md` and `docker/sas/probe_calculated_orderby.sas`. |

Totals: 27 PASS, 0 FAIL.

### 1.4 Review points

- `sum(a,b,0)` is implemented as coalesce, and `coalesce(TOTAL_ECL,0)` is used as written.
- `TOTAL_RELATIONSHIP > 0` is false for a missing value, so ROA is missing.
- A `sum(case …)` over only missing values is missing.
- `count(distinct …)` ignores missing values.
- The SCORE_DATE subquery: when no score qualifies, the subquery returns `.`, and the equality then matches rows with a missing SCORE_DATE.
- MERGE BY with `in=a` and `if a` is a null-safe left join, with missing keys first.
- The column order follows the PDV.
- PROC MEANS: the `n=`, `sum=` and `mean()=` names, the column order, and the CLASS-without-MISSING drop are reproduced.

### 3.1 GX-002 probe output

I ran `docker/sas/probe_calculated_orderby.sas` in `ts-sas-legacy-analytics/sas:local`:

- Without GROUP BY: `Current, Current, 1-29, 30-59` (correct).
- With GROUP BY: `1-29, 30-59, Current` (text order). SAS 9.4 would give `Current, 1-29, 30-59`.

My variant `gx002c.sas` ran three grouped queries:

- `order by K, BKT desc` is honoured (`Current, 30-59, 1-29`).
- `order by K, case when calculated BKT … end desc` is ignored (`1-29, 30-59, Current`).
- `case when calculated BKT = … end as RNK` gives `RNK=0` on every row.

So the root cause is that in a grouped query OpenSAS evaluates `calculated` inside a CASE to a constant. GX-001 is the same family of defect. The golden row order is an OpenSAS artifact, and re-ranking it to SAS 9.4 order is justified.

## Discrepancies and triage

**D-1: sheet-name replacement was case-sensitive. Port bug. FIXED in attempt 2; no regression** (rows 4.2 and 2.8).

**D-2: text starting with `=` was exported as a formula. Port bug. FIXED in attempt 3; no regression** (row 2.10).

**D-9: text equal to an Excel error code was exported as an error cell. Port bug. FIXED and verified** (rows 2.11 and 2.14). `export.py:89-93` sets `data_type = "s"` on every `str` cell of the header and the data rows, which covers both of openpyxl's string type guesses (formula and error code). Cells that openpyxl reads from an existing workbook keep their stored type, so earlier sheets stay correct on re-save. I checked that in a 3-save probe.

**D-10: the D-2 fix made `export_xlsx` quadratic. FIXED and verified** (row 2.12).

**D-7, booleans, D-12, D-6: FIXED and verified** (rows 2.7, 2.13, 4.3 and 3.3). Also fixed: importing `regulatory_report_export` no longer needs Spark (unit test passes), and the RWA `RISK_WEIGHT` sort key now has a comment (`regulatory_report_export.py:27-28`).

**D-13 (new): an object column of `numpy.datetime64[ns]` values is written as an integer. Latent port gap, non-blocking.**
`_rows` calls `v.item()` on any value that has an `item` attribute (`export.py:57`). For a nanosecond `np.datetime64`, `.item()` returns an int (1706659200000000000), and that int is written as a number. Before (`1d2b27c`), openpyxl raised "Cannot convert … to Excel". So this is a loud failure that became silent, and it is introduced by the D-7/boolean change.

Why non-blocking:

- It needs a pandas DataFrame with an *object* column that holds raw numpy datetime64 scalars.
- pandas `datetime64` columns yield `Timestamp` and are written correctly (row 2.13). Day-unit `datetime64[D]` also works.
- Spark `collect()` never yields numpy values, and both Phase 4 jobs pass Spark DataFrames (`regulatory_report_export.py:41` and `customer_profitability.py:117` are the only non-test callers).
- Unlike D-9, it cannot be triggered by warehouse data on a job path.

Suggested fix: call `.item()` only for `np.generic` values that are not `np.datetime64` or `np.timedelta64`. For those two, convert with `pd.Timestamp(v).to_pydatetime()`, or raise.

**D-14 (new): a column name longer than 32,767 characters is cut silently. Non-blocking.** Header cells do not go through `_cell`. SAS variable names have at most 32 characters, so this cannot happen for SAS-faithful data. Routing the header through the same length check would close it.

**D-11: `excel_number_format` maps DATETIME formats to a date-only display. Non-blocking, unchanged.** `export.py:29` still maps `datetime20.` and similar formats to `ddmmmyyyy`. The cell value keeps the time; only the display is wrong. Neither job passes a date or datetime format, and the format map is fixed by the caller, not by the data. Suggested fix: map `DATETIME` to `ddmmmyyyy hh:mm:ss`, and raise on any explicit SAS format that has no mapping.

**D-3: GX-002, Delinquency row order. OpenSAS defect, documented, justified.** Reproduced again (row 3.1).

**D-4: GX-001 on `LLP_Coverage.NPL_COVERAGE_PCT`. OpenSAS defect, documented, justified.** Exactly 2 cells differ (row 2.4).

**D-5: EX-002 and EX-003/OVR-002. Estate defects, documented, justified.** Rows 3.2 and 3.3.

**D-8: latent gaps in the reference implementation. Non-blocking, unchanged.** In `build_reference.profitability()`, a blank customer or account key would not join to the `None` master key, although SAS would join them. The inputs contain no blank keys, so the expected outputs are unaffected. The port handles these cases correctly (row 4.1).

**Observations, non-blocking:**

- Outside Phase 4 scope, unchanged: `read_sas_csv` keeps trailing blanks, which SAS would treat as equal. The current inputs contain none.
- The test suite needs a seeded lakehouse.
- A blank string is written as an empty `<c t="inlineStr"/>` with no value. It reads back as empty, the same as a SAS missing character value, and this is unchanged since attempt 1.

## Commands run (from the repo root)

```bash
LAKEHOUSE_ROOT=/tmp/qa4d/lh ~/venvs/pyspark/bin/python -m migration.scripts.run_phase4 --json /tmp/qa4d/p4.json
LAKEHOUSE_ROOT=/tmp/qa4d/lh PYTHONPATH=$PWD ~/venvs/pyspark/bin/python /tmp/qa4d/dump_port.py /tmp/qa4d/port
~/venvs/pyspark/bin/python /tmp/qa4d/recompute.py /tmp/qa4d/port
~/venvs/pyspark/bin/python /tmp/qa4d/check_xlsx.py /tmp/qa4d/lh/_reports
~/venvs/pyspark/bin/python /tmp/qa4d/export_probes.py
~/venvs/pyspark/bin/python /tmp/qa4d/export_probes2.py
~/venvs/pyspark/bin/python /tmp/qa4d/export_probes3.py
~/venvs/pyspark/bin/python /tmp/qa4d/export_probes4.py
LAKEHOUSE_ROOT=/tmp/qa4d/rrlh ~/venvs/pyspark/bin/python /tmp/qa4d/rerun.py
LAKEHOUSE_ROOT=/tmp/qa4d/probe_lh PYTHONPATH=$PWD ~/venvs/pyspark/bin/python /tmp/qa4d/probes.py
LAKEHOUSE_ROOT=/tmp/qa4d/ptlh ~/venvs/pyspark/bin/python migration/scripts/load_sources.py --only RAW_BANK,RAW_INS,CURATED
LAKEHOUSE_ROOT=/tmp/qa4d/ptlh ~/venvs/pyspark/bin/python -m pytest -q -rA migration/tests
LAKEHOUSE_ROOT=/tmp/qa4d/p3lh ~/venvs/pyspark/bin/python -m migration.scripts.run_phase3 --json /tmp/qa4d/p3.json
docker run --rm --entrypoint bash -v /tmp/qa4d/sascopy:/data/sas -v /tmp/qa4d/sasdbg:/dbg ts-sas-legacy-analytics/sas:local \
  -c "sas -nodms -noterminal -autoexec /opt/sas/custom/Config/autoexec_local.sas -sysin /dbg/<probe>.sas -log /dbg/<probe>.log"   # probe, gx002c
git diff origin/main --stat -- Programs Macro BatchJobs Formats Config Data
git diff 1d2b27c HEAD --stat; git diff f2249e0 HEAD --stat
```

Workspace note: `migration/docs/phase3_validation_report.md` was already modified in the working tree, and not committed, when I started. I did not write it, and I left it untouched.

SIGN-OFF: YES
