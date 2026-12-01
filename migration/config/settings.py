"""Port of Config/autoexec.sas and Config/autoexec_local.sas.

SAS global macro variables become fields of `Settings`. Each LIBNAME becomes a
`Library`: path libraries map to Delta tables under the lakehouse root (or
Unity Catalog schemas on Databricks), and the SAS/ACCESS librefs ORA_DW and
TERA_DW map to read-only JDBC sources.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class JdbcSource:
    url: str
    driver: str
    schema: str
    user_env: str
    password_env: str
    default_user: str = ""
    default_password: str = ""
    fetchsize: int = 5000      # SAS READBUFF=
    batchsize: int = 2000      # SAS INSERTBUFF=
    read_only: bool = True     # SAS ACCESS=READONLY

    @property
    def user(self) -> str:
        return os.environ.get(self.user_env, self.default_user)

    @property
    def password(self) -> str:
        return os.environ.get(self.password_env, self.default_password)

    def options(self) -> dict[str, str]:
        opts = {"url": self.url, "driver": self.driver, "user": self.user,
                "password": self.password, "fetchsize": str(self.fetchsize),
                "batchsize": str(self.batchsize)}
        if "oracle" in self.url:
            # Oracle DATE carries a time part; SAS dates are calendar dates
            opts["oracle.jdbc.mapDateToTimestamp"] = "false"
        return opts


@dataclass(frozen=True)
class Library:
    libref: str
    location: str                    # lakehouse-relative path, or UC schema
    read_only: bool = False
    jdbc: JdbcSource | None = None


# libref -> (location under the lakehouse root, read_only); mirrors the LIBNAME block
PATH_LIBRARIES: dict[str, tuple[str, bool]] = {
    "RAW": ("raw", True),
    "RAW_BANK": ("raw/banking", True),
    "RAW_INS": ("raw/insurance", True),
    "STAGING": ("staging", False),
    "STG_BANK": ("staging/banking", False),
    "STG_INS": ("staging/insurance", False),
    "CURATED": ("curated", False),
    "REPORTS": ("reports", False),
    "ARCHIVE": ("archive", False),
    "BANKING": ("formats/banking", False),
    "INSURANCE": ("formats/insurance", False),
    "COMMON": ("formats/common", False),
}


def _date9(d: date) -> str:
    return d.strftime("%d%b%Y").upper()


def _add_months(d: date, n: int) -> date:
    m = d.month - 1 + n
    return date(d.year + m // 12, m % 12 + 1, 1)


@dataclass(frozen=True)
class Settings:
    environment: str
    data_root: Path
    lakehouse: Path
    business_date: date
    jar_dir: Path
    catalog: str | None = None       # Unity Catalog catalog name; None = path-based Delta
    email_dl: str = "sas-ops@corp.internal"
    email_oncall: str = "oncall-data@corp.internal"
    max_obs_warn: int = 10_000_000
    abort_on_err: bool = True
    libraries: dict[str, Library] = field(default_factory=dict)

    # ---- SAS macro-variable equivalents -------------------------------
    @property
    def curr_dt(self) -> str:                 # &CURR_DT (date9.)
        return _date9(self.business_date)

    @property
    def curr_ym(self) -> str:                 # &CURR_YM (yymmn6.)
        return self.business_date.strftime("%Y%m")

    @property
    def prev_ym(self) -> str:                 # &PREV_YM
        # autoexec_local.sas pins PREV_YM to the seed month; PROD is intnx(month,today,-1)
        if self.environment == "LOCAL":
            return self.curr_ym
        return _add_months(self.business_date, -1).strftime("%Y%m")

    @property
    def fy_start(self) -> date:               # &FY_START = intnx(year, today, 0, B)
        return date(self.business_date.year, 1, 1)

    @property
    def log_path(self) -> Path:
        return self.data_root / "logs"

    @property
    def report_path(self) -> Path:
        return self.data_root / "reports" / "output"

    @property
    def archive_path(self) -> Path:
        return self.data_root / "archive"

    def library(self, libref: str) -> Library:
        try:
            return self.libraries[libref.upper()]
        except KeyError:
            raise KeyError(f"libref {libref!r} is not assigned") from None

    def table_location(self, libref: str, member: str) -> str:
        """Delta path (or UC table name) for LIBREF.MEMBER."""
        lib = self.library(libref)
        if lib.jdbc:
            return f"{lib.jdbc.schema}.{member.upper()}"
        if self.catalog:
            return f"{self.catalog}.{lib.libref.lower()}.{member.lower()}"
        return str(self.lakehouse / lib.location / member.lower())


def _jdbc_sources(environment: str) -> dict[str, JdbcSource]:
    if environment == "PROD":
        return {
            "ORA_DW": JdbcSource(
                url=os.environ.get("ORA_JDBC_URL", "jdbc:oracle:thin:@FINPROD"),
                driver="oracle.jdbc.OracleDriver", schema="DW_BANKING",
                user_env="ORA_UID", password_env="ORA_PWD"),
            "TERA_DW": JdbcSource(
                url=os.environ.get("TERA_JDBC_URL",
                                   "jdbc:teradata://tdprod.internal.corp/DATABASE=ANALYTICS"),
                driver="com.teradata.jdbc.TeraDriver", schema="ANALYTICS",
                user_env="TERA_UID", password_env="TERA_PWD"),
        }
    # LOCAL: Oracle Free container for ORA_DW, Postgres stand-in for TERA_DW
    return {
        "ORA_DW": JdbcSource(
            url=os.environ.get("ORA_JDBC_URL", "jdbc:oracle:thin:@//localhost:1521/FREEPDB1"),
            driver="oracle.jdbc.OracleDriver", schema="DW_BANKING",
            user_env="ORA_UID", password_env="ORA_PWD",
            default_user="DW_BANKING", default_password="dw_banking"),
        "TERA_DW": JdbcSource(
            url=os.environ.get("TERA_JDBC_URL", "jdbc:postgresql://localhost:5433/analytics"),
            driver="org.postgresql.Driver", schema="public",
            user_env="TERA_UID", password_env="TERA_PWD",
            default_user="analytics", default_password="analytics"),
    }


def load_settings(environment: str | None = None, business_date: date | str | None = None) -> Settings:
    env = (environment or os.environ.get("ENVIRONMENT", "LOCAL")).upper()
    if business_date is None:
        business_date = os.environ.get("BUSINESS_DATE")
    if isinstance(business_date, str):
        business_date = datetime.strptime(business_date, "%d%b%Y" if business_date[:2].isdigit()
                                          and business_date[2:5].isalpha() else "%Y-%m-%d").date()
    if business_date is None:
        # LOCAL mirrors autoexec_local.sas (&CURR_DT = 31JAN2024); PROD uses today()
        business_date = date(2024, 1, 31) if env == "LOCAL" else date.today()

    data_root = Path(os.environ.get("DATA_ROOT", "/data/sas"))
    lakehouse = Path(os.environ.get("LAKEHOUSE_ROOT", str(data_root / "lakehouse")))
    libs = {ref: Library(ref, loc, ro) for ref, (loc, ro) in PATH_LIBRARIES.items()}
    for ref, src in _jdbc_sources(env).items():
        libs[ref] = Library(ref, src.schema, True, src)
    return Settings(
        environment=env, data_root=data_root, lakehouse=lakehouse,
        business_date=business_date,
        jar_dir=Path(os.environ.get("MIGRATION_JARS", str(Path.home() / "work" / "jars"))),
        catalog=os.environ.get("UC_CATALOG") or None,
        libraries=libs,
    )
