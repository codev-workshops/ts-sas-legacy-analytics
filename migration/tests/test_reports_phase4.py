"""Phase 4: %export_xlsx replacement and customer_profitability edge semantics."""
from datetime import date

import pytest
from openpyxl import load_workbook
from pyspark.sql import functions as F

from migration.jobs.reports import customer_profitability as P
from migration.utils.export import excel_number_format, export_xlsx, read_xlsx


@pytest.mark.parametrize("sas,xl", [("dollar20.2", '"$"#,##0.00'), ("comma12.", "#,##0"), ("percent8.4", "0.0000%"),
                                    ("8.2", "0.00"), ("date9.", "ddmmmyyyy"), ("datetime20.", "ddmmmyyyy hh:mm:ss"), ("$ACCTTYPE.", None), (None, None)])
def test_excel_number_format(sas, xl):
    assert excel_number_format(sas) == xl


def test_export_xlsx_sheets_replace_and_cells(spark, tmp_path):
    f = tmp_path / "R.xlsx"
    a = spark.createDataFrame([("X", 1.5, date(2024, 1, 31)), ("Y", None, None)], "K string, AMT double, D date")
    assert export_xlsx(a, f, "One", formats={"AMT": "dollar20.2", "D": "date9."}) == 2
    export_xlsx(a.limit(1), f, "Two")
    export_xlsx(a.where("K = 'Y'"), f, "One")                     # replaced in place, order kept
    wb = load_workbook(f)
    assert wb.sheetnames == ["One", "Two"]
    assert read_xlsx(f, "One") == (["K", "AMT", "D"], [["Y", None, None]])
    with pytest.raises(FileExistsError):
        export_xlsx(a, f, "Two", replace=False)
    export_xlsx(a, f, "One", formats={"AMT": "dollar20.2"})
    ws = load_workbook(f)["One"]
    assert ws.cell(2, 2).value == 1.5 and ws.cell(2, 2).number_format == '"$"#,##0.00'
    assert ws.cell(2, 3).value.date() == date(2024, 1, 31)
    with pytest.raises(ValueError):
        export_xlsx(a, f, "bad/name")


def _accts(spark, rows):
    return spark.createDataFrame(rows, "CUSTOMER_ID string, ACCOUNT_ID string, ACCOUNT_TYPE string, "
                                       "CUSTOMER_SEGMENT string, REGION_CODE string, BRANCH_ID string, "
                                       "CURRENT_BALANCE double, INTEREST_RATE double, SNAPSHOT_DATE date")


ME = date(2024, 1, 31)


def test_profitability_merge_tiers_and_missing(spark):
    a = _accts(spark, [("C1", "A1", "CC", "RET", "W", "B1", 12000.0, 0.12, ME),       # lending 120
                       ("C1", "A2", "CHK", "RET", "W", "B1", 1200.0, 0.01, ME),       # deposit 1
                       ("C2", "A3", "MTG", "PB", "NE", "B2", 0.0, 0.05, ME),          # TR = 0 -> ROA missing
                       ("C3", "A4", "SAV", None, "NE", "B2", None, 0.02, ME),         # missing balance
                       ("C4", "A5", "CC", "RET", "W", "B1", 100.0, 0.1, date(2023, 12, 31))])  # other snapshot
    ii = P.interest_income(a, ME)
    t = spark.createDataFrame([("C1", "FEE", -10.0, ME), ("C1", "INT", 2.0, ME), ("C1", "FEE", 5.0, date(2023, 12, 1))],
                              "CUSTOMER_ID string, TRANSACTION_TYPE string, TRANSACTION_AMOUNT double, "
                              "TRANSACTION_DATE date")
    fee = P.fee_income(t, ME.replace(day=1), ME)
    el = spark.createDataFrame([("C2", 50.0)], "CUSTOMER_ID string, TOTAL_ECL double")
    got = {r.CUSTOMER_ID: r for r in P.pnl(ii, fee, el, "202401").collect()}
    assert sorted(got) == ["C1", "C2", "C3"]
    c1, c2, c3 = got["C1"], got["C2"], got["C3"]
    assert c1.NET_INTEREST_INCOME == pytest.approx(119.0) and c1.FEE_INCOME == 10.0 and c1.TXN_VOLUME == 2.0
    assert c1.TOTAL_REVENUE == pytest.approx(129.0) and c1.NET_PROFIT == pytest.approx(99.0)   # 2 accts * 15
    assert c1.PROFIT_TIER == "Marginal" and c1.ROA == pytest.approx(99.0 * 12 / 13200.0)
    assert c2.FEE_INCOME is None and c2.NET_PROFIT == pytest.approx(-65.0) and c2.ROA is None
    assert c2.PROFIT_TIER == "Unprofitable"
    assert c3.NET_INTEREST_INCOME is None and c3.TOTAL_REVENUE == 0.0 and c3.TOTAL_RELATIONSHIP is None
    assert c3.ROA is None and c3.NUM_ACCOUNTS == 1.0
    seg = [(r.CUSTOMER_SEGMENT, r.N_CUSTOMERS) for r in P.segment_profitability(P.pnl(ii, fee, el, "202401")).collect()]
    assert seg == [("PB", 1.0), ("RET", 1.0)]                       # missing segment (C3) dropped


@pytest.mark.parametrize("npf,tier", [(500.0, "Highly Profitable"), (499.99, "Profitable"), (100.0, "Profitable"),
                                      (0.0, "Marginal"), (-0.01, "Unprofitable")])
def test_profit_tier_boundaries(spark, npf, tier):
    # one CHK account with zero balance: NET_PROFIT = FEE - 15
    a = _accts(spark, [("C1", "A1", "CHK", "RET", "W", "B1", 0.0, 0.0, ME)])
    fee = spark.createDataFrame([("C1", npf + 15, 0.0, 1.0)], "CUSTOMER_ID string, FEE_INCOME double, "
                                                              "INT_CREDITED double, TXN_VOLUME double")
    el = spark.createDataFrame([], "CUSTOMER_ID string, TOTAL_ECL double")
    assert P.pnl(P.interest_income(a, ME), fee, el, "202401").first().PROFIT_TIER == tier


def test_ecl_latest_score_and_missing_subquery(spark):
    s = spark.createDataFrame([("C1", 1.0, date(2024, 1, 31)), ("C1", 9.0, date(2024, 2, 29)),
                               ("C2", 2.0, date(2024, 1, 15)), ("C3", 4.0, None)],
                              "CUSTOMER_ID string, EXPECTED_LOSS double, SCORE_DATE date")
    assert [(r.CUSTOMER_ID, r.TOTAL_ECL) for r in P.ecl(s, ME).collect()] == [("C1", 1.0)]
    # no SCORE_DATE <= month end -> subquery is missing -> SAS `SCORE_DATE = .` picks missing dates
    assert [(r.CUSTOMER_ID, r.TOTAL_ECL) for r in P.ecl(s, date(2023, 12, 31)).collect()] == [("C3", 4.0)]


def test_customer_id_null_account_matches_like_sas(spark, monkeypatch):
    t = spark.createDataFrame([("T1", None), ("T2", "A1")], "TRANSACTION_ID string, ACCOUNT_ID string")
    m = spark.createDataFrame([(None, "CNULL"), ("A1", "C1")], "ACCOUNT_ID string, CUSTOMER_ID string")
    monkeypatch.setattr(P, "read_table", lambda *_: m)
    got = sorted((r.TRANSACTION_ID, r.CUSTOMER_ID) for r in P.with_customer_id(spark, None, t).collect())
    assert got == [("T1", "CNULL"), ("T2", "C1")]
    assert P.with_customer_id(spark, None, m) is m                 # already has CUSTOMER_ID


def test_export_xlsx_sheet_names_case_insensitive(spark, tmp_path):
    f = tmp_path / "C.xlsx"
    a = spark.createDataFrame([("X",)], "K string")
    export_xlsx(a, f, "S1")
    export_xlsx(a, f, "Other")
    export_xlsx(a.where("K = 'none'"), f, "s1")                    # replaces S1 in place
    assert load_workbook(f).sheetnames == ["s1", "Other"]
    assert read_xlsx(f, "s1") == (["K"], [])
    with pytest.raises(FileExistsError):
        export_xlsx(a, f, "OTHER", replace=False)


def test_export_xlsx_text_starting_with_equals_stays_text(spark, tmp_path):
    f = tmp_path / "F.xlsx"
    vals = ["=1+1", "=SUM(B2:B9)", "a=b", "#N/A", "#DIV/0!", "#VALUE!", "#REF!", "#NAME?", "#NUM!", "#NULL!"]
    export_xlsx(spark.createDataFrame([(v,) for v in vals], "K string"), f, "S")
    ws = load_workbook(f)["S"]
    assert [ws.cell(i, 1).data_type for i in range(1, len(vals) + 2)] == ["s"] * (len(vals) + 1)
    assert read_xlsx(f, "S")[1] == [[v] for v in vals]
    import pandas as pd
    assert pd.read_excel(f, sheet_name="S", keep_default_na=False)["K"].tolist() == vals


def test_export_xlsx_value_types_and_limits(tmp_path):
    import pandas as pd
    f = tmp_path / "V.xlsx"
    export_xlsx(pd.DataFrame({"B": [True, False], "X": [float("nan"), float("inf")]}), f, "S")
    assert read_xlsx(f, "S")[1] == [[1, None], [0, None]]
    with pytest.raises(ValueError):
        export_xlsx(pd.DataFrame({"T": ["x" * 32768]}), f, "S")
    for bad in ["'q'", "q'", "History", "HISTORY"]:
        with pytest.raises(ValueError):
            export_xlsx(pd.DataFrame({"T": ["x"]}), f, bad)


def test_regulatory_export_imports_without_spark():
    import subprocess
    import sys
    subprocess.run([sys.executable, "-c", "import migration.jobs.reports.regulatory_report_export"], check=True)


def test_export_xlsx_numpy_and_pandas_datetimes(tmp_path):
    import numpy as np
    import pandas as pd
    from datetime import datetime
    f = tmp_path / "D.xlsx"
    df = pd.DataFrame({"T": pd.Series([np.datetime64("2024-01-31T10:20:30", "ns"), np.datetime64("NaT", "ns")], dtype=object),
                       "P": [pd.Timestamp("2024-01-31 10:20:30"), pd.NaT]})
    export_xlsx(df, f, "S", formats={"T": "datetime20."})
    ws = load_workbook(f)["S"]
    assert ws.cell(2, 1).value == datetime(2024, 1, 31, 10, 20, 30) and ws.cell(2, 2).value == ws.cell(2, 1).value
    assert ws.cell(3, 1).value is None and ws.cell(3, 2).value is None
    assert ws.cell(2, 1).number_format == "ddmmmyyyy hh:mm:ss"
    with pytest.raises(ValueError):
        export_xlsx(pd.DataFrame({"x" * 32768: [1]}), f, "S")
