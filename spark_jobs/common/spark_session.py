"""SparkSession factory used by every Spark job."""

from __future__ import annotations

from pyspark.sql import SparkSession


def build_spark(app_name: str) -> SparkSession:
    """Return a SparkSession configured for the POC.

    JDBC drivers (MSSQL + Postgres) are baked into the Spark image so we do
    not need to add ``spark.jars.packages`` at runtime.
    """
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
