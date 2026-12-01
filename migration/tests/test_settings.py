"""config.settings vs Config/autoexec_local.sas / autoexec.sas."""
import re
from datetime import date

from migration.config.settings import PATH_LIBRARIES, REPO_ROOT, load_settings


def test_local_macro_variables_match_autoexec_local():
    s = load_settings("LOCAL")
    src = (REPO_ROOT / "Config" / "autoexec_local.sas").read_text()
    lets = dict(re.findall(r"%let\s+(\w+)\s*=\s*([^;]*);", src))
    assert s.curr_dt == lets["CURR_DT"].strip()
    assert s.curr_ym == lets["CURR_YM"].strip()
    assert s.prev_ym == lets["PREV_YM"].strip()
    assert s.fy_start.strftime("%d%b%Y").upper() == lets["FY_START"].strip()
    assert s.email_dl == lets["EMAIL_DL"].strip()
    assert s.email_oncall == lets["EMAIL_ONCALL"].strip()
    assert s.max_obs_warn == int(lets["MAX_OBS_WARN"])
    assert s.abort_on_err == (lets["ABORT_ON_ERR"].strip() == "Y")


def test_prod_dates_follow_autoexec():
    s = load_settings("PROD", business_date=date(2024, 3, 15))
    assert (s.curr_dt, s.curr_ym, s.prev_ym) == ("15MAR2024", "202403", "202402")
    assert load_settings("PROD", business_date=date(2024, 1, 5)).prev_ym == "202312"


def test_every_libname_is_assigned():
    src = (REPO_ROOT / "Config" / "autoexec.sas").read_text()
    librefs = {m.upper() for m in re.findall(r"^libname\s+(\w+)", src, re.M | re.I)}
    s = load_settings("PROD")
    assert librefs == set(s.libraries)
    readonly = {m.upper() for m in re.findall(r"^libname\s+(\w+)[^;]*access=readonly", src, re.M | re.I | re.S)}
    assert readonly == {k for k, v in s.libraries.items() if v.read_only}
    assert set(PATH_LIBRARIES) | {"ORA_DW", "TERA_DW"} == librefs


def test_prod_jdbc_drivers():
    s = load_settings("PROD")
    assert s.library("ORA_DW").jdbc.driver == "oracle.jdbc.OracleDriver"
    assert s.library("TERA_DW").jdbc.driver == "com.teradata.jdbc.TeraDriver"
    assert s.library("ORA_DW").jdbc.schema == "DW_BANKING"
