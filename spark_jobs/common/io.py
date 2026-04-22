"""Thin IO helpers for Spark jobs (JDBC + CSV + parquet)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession


def read_mssql(spark: SparkSession, url: str, table: str, user: str, password: str) -> DataFrame:
    return (
        spark.read.format("jdbc")
        .option("url", url)
        .option("dbtable", table)
        .option("user", user)
        .option("password", password)
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
        .load()
    )


def read_csv_with_header(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.option("header", "true").option("inferSchema", "true").csv(path)


def write_parquet(df: DataFrame, path: str, mode: str = "overwrite") -> None:
    df.write.mode(mode).parquet(path)
