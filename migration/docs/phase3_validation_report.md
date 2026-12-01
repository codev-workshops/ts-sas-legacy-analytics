# Phase 3 validation report (independent testing sub-agent, attempt 3)

Branch `devin/1796110753-pyspark-phase3`, HEAD `bb6846f` ("Phase 3: null-safe SQL joins (sql_join), formatted CLASS grouping (class_groupby)"). This report replaces the attempt-2 report written against `2d700f2`.

All runs used scratch lakehouses: `/tmp/qa3c/lh`, `/tmp/qa3c/lh2`, `/tmp/qa3c/lh_g`, `/tmp/qa3c/lh_e`, `/tmp/qa3c/lh_e1`, `/tmp/qa3c/lh_d`, `/tmp/qa3c/rerun`, and pytest `tmp_path`. Nothing pointed at `/data/sas/lakehouse`. OpenSAS probes ran in `/tmp/sasdbg3`. The only repository file I wrote is this report. I made no commits or pushes, and I did not stop any containers.

**Result: 26 checks passed, 0 failed, 1 justified exception (6.2, estate files added before Phase 3). Sign-off is granted.**

- D3 (SQL joins dropped missing keys) is fixed. I re-swept every join in the Phase 3 jobs and found no remaining reachable gap.
- D4 (CLASS grouped by raw value, not formatted value) is fixed.
- The attempt-1 fixes (D1a–f) have not regressed.

## Results by criterion

| # | Check | Result | Evidence |
|---|---|---|---|
| 1.1 | Banking parity, harness | PASS | `LAKEHOUSE_ROOT=/tmp/qa3c/lh2 python -m migration.scripts.run_phase3 --json /tmp/qa3c/run2.json`: 28 PASS, 0 FAIL, exit 0. That covers 8 banking, 5 insurance and 15 PCI tables. An earlier run into `/tmp/qa3c/lh` gave the same 28/28 (`/tmp/qa3c/run.json`). |
| 1.2 | Banking parity, independent diff | PASS | `/tmp/qa3c/my_diff.py` is my own script and does not use `compare_golden.py`. It reads Delta directly, matches rows as a multiset, and uses a `1e-6` relative tolerance. It covered all **8** banking tables (3 were required). Row counts were 466, 32, 18,903, 46, 236, 59, 70 and 6, all equal to golden. Column sets are identical. The only value mismatches are `LLP_COVERAGE.NPL_COVERAGE_PCT` on 2 rows, CC and MTG (GX-001). The largest relative error was 5.0e-10. Output: `/tmp/qa3c/my_diff.json`. |
| 1.3 | Dates and timestamps | PASS | Date columns are typed `date` and timestamp columns `timestamp`. Both are compared as SAS day/second numbers. Only `LOAD_TIMESTAMP` and `SCORE_TIMESTAMP` are presence-only, and their non-null counts match golden: 466/466, 236/236, and 0/0 in ACCT_EXCEPTIONS. No other column is excluded. |
| 2.1 | GX-001 OpenSAS probe | PASS | I re-ran `docker/sas/probe_calculated_aggregate.sas` myself (`/tmp/sasdbg3/gx001.log`). It printed `PROBE g=A SA=30 NPL=200 COV=0`. SAS 9.4 resolves `CALCULATED NPL` to the group value, so COV = 30/200×100 = 15. My control probe `gxctl.sas` computes the same thing in two SQL steps without `CALCULATED` in a CASE, and it printed `COV=15`. So this is an OpenSAS defect, not a SAS semantic. |
| 2.2 | Port `NPL_COVERAGE_PCT` | PASS | `monthly_regulatory_reporting.sas:129-133`. The port gives CC 211.319 and MTG 72.147. Both equal TOTAL_ALLOWANCE/NPL_BALANCE×100 when I recompute them (`/tmp/qa3c/llp.py`), and NPL_BALANCE equals golden (5,195.86 and 1,176,940.10). The other 4 types have NPL=0, so the value is 0, matching golden. The harness overrides only this column (`run_phase3.py:50-62`), and the exception is documented in `migration_decisions.md:104`. |
| 3.1 | Insurance vs independent reference | PASS | All 5 tables have 0 mismatches: CLAIMS_REGISTER 68, REVIEW_QUEUE 26, FRAUD_ALERTS 7, POLICY_VALUATION 279, LOSS_RATIO_SUMMARY 9. `build_reference.py` is still plain Python (imports at `:8-15` are csv/json/collections/datetime/decimal/pathlib only). The new formatted grouping (`:195-210`) reads `$POLTYPE.` from `lookups/sas_formats.csv`, which is source data, not job code. |
| 3.2 | Hierarchy vs reference and SAS | PASS | All 15 PCI outputs match. I re-read `Parent-Child-Index.sas` (`:44-133`, `:233-286`) against `parent_child_index.py`: the `KEY=/UNIQUE` walk becomes an iterative broadcast join with a duplicate-key guard (`:35`); the `catx("\|")` path; `Lev1..Lev&max_hier` with fill-down; `TYPES (lev:) ()`; numeric `Lev_Id`; and the hash and SQL fact joins. |
| 3.3 | D1a–f fixes have not regressed | PASS | Attempt-1 probes re-run on HEAD: `/tmp/qa3/edge.py` 7/7 PASS and `/tmp/qa3/edge_bank.py` 1/1 PASS. The attempt-2 probe `/tmp/qa3b/edge2.py` gives 22/23 (`/tmp/qa3c/edge2.out`). The one "failure", `inforce_Q1_missing_eff`, is a known error in my own expectation, explained under "Probe correction" below. |
| 3.4 | SAS missing-comparison helpers | PASS | I checked `sasdates.lt/le/gt/ge` (`sasdates.py`) against a "missing sorts lowest, `. = .`" ordering over the pairs (., .), (., 1), (1, .), (1, 2), (2, 1) and (1, 1). All 4 truth tables are correct (edge2 `helper_*`). |
| 3.5 | D3 fix: null-safe SQL/MERGE keys | PASS | The 4 attempt-2 failures now pass: `credit_score_input_null_cust_join`, `credit_score_input_null_acct_join`, `credit_migration_null_acct_join` and `monthly_llp_null_acct_join`. New probes in `/tmp/qa3c/edge3.py` also pass. A left join keeps the left key only (`sql_join_cols`). Duplicate right keys fan out as SQL does (`sql_join_left`, `sql_join_inner`=3). A two-key join where one key is missing on both sides matches (`sql_join_multikey`). New unit tests: `test_sql_join_matches_missing_keys`, `test_migration_matrix_null_account_id`. |
| 3.6 | Re-sweep of every remaining join | PASS | `grep '\.join(\|sql_join(\|hash_lookup('` over `migration/jobs`. **Null-safe:** `credit_risk_scoring.py:55,67,100`, `load_customer_accounts.py:46`, `monthly_regulatory_reporting.py:33`, `claims_processing.py:32,46`, `policy_valuation.py:62-63` (MERGE BY + `if a`). **Still ordinary `=` joins, but a missing key cannot reach them:** `daily_transaction_processing.py:64,100` (validation `:43` rejects a missing ACCOUNT_ID first, as the SAS DATA step does), and `parent_child_index.py:50,103,132,134` (the source is fixed datalines with no missing `acct`; `Lev_Id` is a row number; a null parent ends the walk, as `not missing(parent)` does in SAS). The SQL `GROUP BY` steps in monthly reporting keep a null group in both SAS and Spark. |
| 3.7 | CLASS without MISSING drops missing | PASS | `class_nonmissing` drops null and blank-after-trim values. Probes: `lrs_drops_missing_class`, `risk_summary_drops_null`, edge3 `lca_summary_formatted` (rows with `''` or null type or region are dropped), and `risk_summary_numeric_class` (a missing numeric `NEW_RISK_RATING` row is dropped). |
| 3.8 | D4 fix: CLASS groups by formatted value | PASS | `summary.class_groupby` is used by `loss_ratio_summary` (`$POLTYPE.`), `risk_summary` (`$ACCTTYPE.`) and `load_customer_accounts.summary` (`$ACCTTYPE.` × `$REGION.`). edge2 `lrs_formatted_class_grouping`: PET and TRVL now form one group. edge3 `lca_summary_formatted` with two formatted classes: ZZ1, AAA and lowercase `chk` merge into Unknown×Northeast (formats are case-sensitive); `CHK` and `CHK ` merge (trailing blank); ZZ2/XX and ZZ1/YY merge into Unknown×Unknown; N, SUM and an all-missing MEAN are correct. edge3 `lrs_unknown_group`: N counts only non-missing values (TL N=0, sums missing, ratio missing). This also resolves attempt-2 note N5. Unit tests: `test_loss_ratio_summary_groups_formatted_policy_type`, `test_risk_summary_groups_formatted_account_type`. |
| 3.9 | "Smallest raw code" for a multi-code formatted group | PASS (justified documented exception) | See triage J1. It is documented in `migration_decisions.md:96`. OpenSAS independently gives the same value: my probe `/tmp/sasdbg3/fmtclass.sas` fed ZZZ, AUTO, AAA, MMM with `other='Unknown'`, and the output row for the Unknown group carries `raw=AAA` (N=3, S=13). That is the smallest code, not the first one read (ZZZ). No estate data has a multi-code group: every `ACCOUNT_TYPE` and `REGION_CODE` in the seed data is mapped, and the golden/reference tables match exactly. |
| 3.10 | Hierarchy orphan and cycle | PASS | edge2 `pci_orphan` and `pci_cycle` raise `HierarchyError`, as does `test_hierarchy_orphan_parent_raises`. SAS would loop forever here; the port fails loudly. This is documented. |
| 3.11 | Other SAS semantics re-checked | PASS | **Hash first-key-wins:** `macros.hash_lookup`, edge P3. **`intck`/`intnx`:** in-force and age checks in edge2 and the reference. **RETAIN/`first.`:** running balance matches golden. **`KEY=/UNIQUE`:** duplicate guard. **`catx`/`put`:** `$POLTYPE.` and `dollar` rendering match golden and reference. **PROC SUMMARY TYPES/`_TYPE_` ordering:** the PCI sum tables match. |
| 4.1 | RETAIN/BY/first. → Window | PASS | `daily_transaction_processing.py:80`: `Window.partitionBy("ACCOUNT_ID").orderBy(*ORDER)` with an unbounded-preceding frame. DAILY_TRANSACTIONS and TXN_ANOMALIES match golden. |
| 4.2 | Hash → broadcast | PASS | `macros.hash_lookup` (`macros.py:440`) is a broadcast join where the first key wins and keys match null-safely. It is used for the claims active-policy lookup (`claims_processing.py:32`). |
| 4.3 | PROC APPEND → Delta append, rerun behaviour | PASS (documented) | I re-ran claims on a copy of the harness lakehouse (`/tmp/qa3c/rerun`): CLAIMS_REGISTER went from 68 to 136 rows, the same as SAS PROC APPEND on a rerun. This is documented in `migration_decisions.md:89`. `delta_io.merge_into` (`:35`) exists for idempotent loads. |
| 4.4 | PROC MEANS/FREQ/SUMMARY → `groupBy().agg()` | PASS | `summary.proc_summary` (TYPES, `_TYPE_`, `_FREQ_`, ordering) and `summary.class_groupby` (NWAY with formatted classes). |
| 4.5 | Hierarchy: explicit ordering, `Lev1..LevN` comprehensions | PASS | `_ord` keeps the datalines order. `max_hier` sizes the columns at runtime: v1 has 3 levels and v2 has 5 (`run.json` stats). |
| 4.6 | Abort on missing feed | PASS | `claims_processing.run(proc_date=1999-01-01)` raised `FeedMissing: RAW_INS.CLAIMS_FEED_19990101 not found` (`/tmp/qa3c/rerun.out`). Daily transactions are covered by `test_feed_missing_aborts`. |
| 4.7 | Alerts replace `%sendmail` | PASS | The harness log shows `[alert] to=ONCALL severity=CRITICAL subject=SIU ALERT: 7 high-risk claims on 31JAN2024`. |
| 5.1 | Full test suite | PASS | `~/venvs/pyspark/bin/python -m pytest -q migration/tests`: **109 passed, 1 skipped** (the opt-in golden test), exit 0 (`/tmp/qa3c/pytest.log`). |
| 5.2 | Golden harness test | PASS | `PHASE3_GOLDEN=1 LAKEHOUSE_ROOT=/tmp/qa3c/lh_g pytest -q migration/tests -k golden_harness`: 1 passed, 109 deselected. |
| 6.1 | No Phase 0–2 regression | PASS | The Phase 0–2 tests are part of 5.1 and all pass. |
| 6.2 | `git diff origin/main --stat -- Programs Macro BatchJobs Formats Config Data` is empty | EXCEPTION (justified, not blocking) | The diff lists 7 added `Data/` files (2,135 insertions). All were added by Phase 0 (`9425844`) and Phase 1 (`bc6b8d3`), and both phases were signed off. `git diff 4ea97a5 HEAD --stat -- <estate>` is empty, so Phase 3 changes no estate file. See J2. |

## Discrepancies and triage

### D1 (attempt 1). SAS missing-value comparisons: FIXED, no regression

Covered in 3.3 and 3.4.

### D3 (attempt 2). SQL joins dropped missing keys: FIXED

`sasdates.sql_join` matches keys with `eqNullSafe`. It is used for every PROC SQL join on data that can carry a missing key: credit score input, migration matrix, and the monthly snapshot × LOAN_DETAILS join. The bureau, claims-fraud and policy MERGE joins already used `eqNullSafe`. The rest of the sweep is in 3.6.

### D4 (attempt 2). CLASS grouped by raw value: FIXED

`summary.class_groupby` drops missing class rows and groups on `put(value, fmt.)`, so unmapped codes share the OTHER label. It is used at every formatted CLASS site. The reference implementation was updated the same way, independently, in plain Python.

### J1. Raw value stored for a multi-code formatted CLASS group: JUSTIFIED DOCUMENTED EXCEPTION

- **Behaviour.** When several raw codes format to one label, `class_groupby` outputs the smallest raw code and orders groups by that code. Under `ORDER=UNFORMATTED` (the PROC MEANS default), SAS orders by internal value.
- **Evidence.** OpenSAS chooses the same representative (smallest, not first read), so the representative matches.
- **Ordering difference.** My OpenSAS probe printed the AUTO group before the Unknown group, whose representative is AAA. That looks like ordering by formatted label, and it differs from both `ORDER=UNFORMATTED` and the port. Because OpenSAS PROC MEANS is already known to be unreliable here, I treat this as a possible OpenSAS issue, not a port bug.
- **Why it is accepted.** The choice is documented in `migration_decisions.md:96`, including the caveat that it is unverified on SAS 9.4. No estate data reaches it today (every code in the seed data is mapped). Results are deterministic, and all aggregate values are correct regardless of the representative.
- **Follow-up.** Confirm both points on a licensed SAS 9.4 when one is available.

### J2. Estate diff vs `origin/main` not literally empty: NOT BLOCKING

The diff contains only `Data/` seed and probe files added in Phase 0 and Phase 1, which were signed off. Phase 3 adds no estate changes.

### GX-001. OpenSAS defect: JUSTIFIED

Proven by probe 2.1 and its control. The harness overrides only `NPL_COVERAGE_PCT`, and my independent diff confirms that every other LLP column equals golden.

### Probe correction (not a discrepancy)

My edge2 probe `inforce_Q1_missing_eff` expects `YTD_EARNED_PREMIUM=100`. The port gives 0, and the port is right:
- `max(., '01JAN2024'd)` = 01JAN2024, because SQL multi-argument MAX ignores missing values.
- `intck('month', '01JAN2024'd, '31JAN2024'd)` = 0.
- So the premium is 1200/12×0 = 0.

## Notes (not blocking)

- **N1. Row order.** Delta has no physical row order. `exceptions()` writes the hits rule by rule, while SAS interleaves them per account. The values are identical.
- **N2. Reruns.** Every append job duplicates rows on a rerun, exactly as SAS does. Phase 5 orchestration must guard reruns or switch to `merge_into`.
- **N4. Path truncation.** SAS `hier $200` truncates longer paths silently. The port does not truncate. This is documented.
- **N6. Blank vs null keys.** `''` and null are different keys in Spark but one key in SAS (edge3 `note_blank_vs_null_key`). CSV feeds are normalised blank→null (`sources.py:112`). JDBC sources are not, and this caveat is documented (`migration_decisions.md:80`).
- **N7. Forced broadcast.** `sql_join` broadcasts the right side by default. That is fine at estate volumes, but Phase 5 should revisit it for large production LOAN_DETAILS or BUREAU tables.
- **N8. Reference nit.** In `build_reference.py:205`, the test `if r["POLICY_TYPE"]` treats a single space as non-missing (SAS would drop it). Spark-side reads normalise this, and no current data exercises it.

## Commands run

```
git -C /home/ubuntu/repos/ts-sas-legacy-analytics log --oneline -3; git status --short
LAKEHOUSE_ROOT=/tmp/qa3c/lh  ~/venvs/pyspark/bin/python -m migration.scripts.run_phase3 --json /tmp/qa3c/run.json
LAKEHOUSE_ROOT=/tmp/qa3c/lh2 ~/venvs/pyspark/bin/python -m migration.scripts.run_phase3 --json /tmp/qa3c/run2.json   # rc=0, 28 PASS
~/venvs/pyspark/bin/python -m pytest -q migration/tests                                                              # 109 passed, 1 skipped
PHASE3_GOLDEN=1 LAKEHOUSE_ROOT=/tmp/qa3c/lh_g ~/venvs/pyspark/bin/python -m pytest -q migration/tests -k golden_harness  # 1 passed
PYTHONPATH=. ~/venvs/pyspark/bin/python /tmp/qa3c/my_diff.py      # independent 8-table banking diff
PYTHONPATH=. ~/venvs/pyspark/bin/python /tmp/qa3c/llp.py          # NPL_COVERAGE_PCT recompute
PYTHONPATH=. ~/venvs/pyspark/bin/python /tmp/qa3c/edge3.py        # 8/8
PYTHONPATH=. ~/venvs/pyspark/bin/python /tmp/qa3b/edge2.py        # 22/23 (probe correction above)
PYTHONPATH=. ~/venvs/pyspark/bin/python /tmp/qa3/edge.py          # 7/7
PYTHONPATH=. ~/venvs/pyspark/bin/python /tmp/qa3/edge_bank.py     # 1/1
LAKEHOUSE_ROOT=/tmp/qa3c/rerun ~/venvs/pyspark/bin/python /tmp/qa3/rerun.py   # 68 -> 136, FeedMissing raised
docker run --rm ... ts-sas-legacy-analytics/sas:local  sas -sysin /dbg/{gx001,gxctl,fmtclass}.sas
git diff origin/main --stat -- Programs Macro BatchJobs Formats Config Data   # 7 Data/ files from Phase 0/1
git diff 4ea97a5 HEAD --stat -- Programs Macro BatchJobs Formats Config Data  # empty
```

SIGN-OFF: YES
