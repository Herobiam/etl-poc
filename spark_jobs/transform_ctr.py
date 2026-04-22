"""Spark job: apply CTR business rules and write curated parquet.

Usage:
    spark-submit transform_ctr.py \
        --logical-date 2026-04-22 \
        --threshold-nad 100000

Reads the staging zone, joins transactions to customers + branches, converts
amounts to NAD using the mock API's FX rates, filters to reportable rows,
and writes to ``{curated_root}/ctr_reportable/dt=YYYY-MM-DD/``.
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.request
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from spark_jobs.common.spark_session import build_spark  # noqa: E402

DEFAULT_ELIGIBLE_TYPES = ("CASH_DEPOSIT", "CASH_WITHDRAWAL")


def fetch_fx_rates(url: str) -> dict[str, float]:
    with urllib.request.urlopen(url, timeout=10) as resp:  # noqa: S310 - POC mock API
        body = json.loads(resp.read().decode("utf-8"))
    return {k: float(v) for k, v in body["rates"].items()}


def build_fx_df(spark: SparkSession, fx_rates: dict[str, float]) -> DataFrame:
    schema = T.StructType(
        [
            T.StructField("currency", T.StringType(), False),
            T.StructField("rate", T.DoubleType(), False),
        ]
    )
    rows = [(ccy, rate) for ccy, rate in fx_rates.items()]
    return spark.createDataFrame(rows, schema=schema)


def apply_ctr_rule(
    transactions: DataFrame,
    customers: DataFrame,
    branches: DataFrame,
    fx: DataFrame,
    *,
    threshold_nad: float,
    eligible_types: tuple[str, ...] = DEFAULT_ELIGIBLE_TYPES,
    logical_date: str,
) -> DataFrame:
    joined = (
        transactions.alias("t")
        .join(customers.alias("c"), F.col("t.customer_id") == F.col("c.customer_id"), "left")
        .join(branches.alias("b"), F.col("t.branch_id") == F.col("b.branch_id"), "left")
        .join(fx.alias("f"), F.col("t.currency") == F.col("f.currency"), "left")
    )

    amount_nad = F.when(
        F.col("t.currency") == F.lit("NAD"), F.col("t.amount").cast("double")
    ).otherwise(F.col("t.amount").cast("double") / F.col("f.rate"))

    return (
        joined.where(F.col("t.transaction_type").isin(list(eligible_types)))
        .withColumn("amount_nad", F.round(amount_nad, 2))
        .where(F.col("amount_nad") >= F.lit(threshold_nad))
        .select(
            F.col("t.transaction_id").alias("transaction_id"),
            F.lit(logical_date).cast("date").alias("logical_date"),
            F.col("t.customer_id").alias("customer_id"),
            F.col("c.full_name").alias("customer_name"),
            F.col("t.branch_id").alias("branch_id"),
            F.col("b.branch_name").alias("branch_name"),
            F.col("b.country_code").alias("country_code"),
            F.col("t.transaction_date").alias("transaction_date"),
            F.col("t.amount").cast("decimal(18,2)").alias("amount_original"),
            F.col("t.currency").alias("currency_original"),
            F.col("amount_nad").cast("decimal(18,2)").alias("amount_nad"),
            F.col("t.transaction_type").alias("transaction_type"),
            F.col("t.channel").alias("channel"),
        )
    )


def main(
    logical_date: str,
    threshold_nad: float,
    fx_url: str,
    staging_root: str,
    curated_root: str,
) -> None:
    spark = build_spark("goaml_transform_ctr")
    try:
        transactions = spark.read.parquet(f"{staging_root}/transactions/dt={logical_date}")
        customers = spark.read.parquet(f"{staging_root}/customers")
        branches = spark.read.parquet(f"{staging_root}/branches")
        fx = build_fx_df(spark, fetch_fx_rates(fx_url))

        curated = apply_ctr_rule(
            transactions,
            customers,
            branches,
            fx,
            threshold_nad=threshold_nad,
            logical_date=logical_date,
        )

        out_path = f"{curated_root}/ctr_reportable/dt={logical_date}"
        curated.write.mode("overwrite").parquet(out_path)
        print(f"[transform_ctr] logical_date={logical_date} rows={curated.count()} -> {out_path}")
    finally:
        spark.stop()


def _parse_args(argv: list[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--logical-date", required=True)
    p.add_argument("--threshold-nad", type=float, default=100000.0)
    p.add_argument("--fx-url", default="http://mock-api:8000/fx-rates")
    p.add_argument("--staging-root", default="/opt/data/staging")
    p.add_argument("--curated-root", default="/opt/data/curated")
    return p.parse_args(argv)


if __name__ == "__main__":
    args = _parse_args(sys.argv[1:])
    main(
        args.logical_date,
        args.threshold_nad,
        args.fx_url,
        args.staging_root,
        args.curated_root,
    )
