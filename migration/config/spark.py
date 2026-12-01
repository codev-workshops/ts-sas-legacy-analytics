"""Spark session initialisation (replaces the SAS session options in autoexec.sas)."""
from __future__ import annotations

from pyspark.sql import SparkSession

from .settings import Settings, load_settings

_SAS_OPTION_EQUIVALENTS = {
    # compress=yes -> columnar compression is native to Delta/Parquet
    "spark.sql.parquet.compression.codec": "zstd",
    # SAS names are case-insensitive (validvarname=v7)
    "spark.sql.caseSensitive": "false",
    # SAS dates are naive calendar dates; keep timestamps in one zone
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.sql.shuffle.partitions": "8",
    "spark.ui.enabled": "false",
}


def get_spark(settings: Settings | None = None, app_name: str = "sas-migration") -> SparkSession:
    settings = settings or load_settings()
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    jars = sorted(str(p) for p in settings.jar_dir.glob("*.jar")) if settings.jar_dir.exists() else []
    builder = SparkSession.builder.appName(app_name).master("local[*]")
    for k, v in _SAS_OPTION_EQUIVALENTS.items():
        builder = builder.config(k, v)
    if jars:
        builder = builder.config("spark.jars", ",".join(jars))
    from delta import configure_spark_with_delta_pip
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
