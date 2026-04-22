"""Spark job: extract transactions + reference data into the staging zone.

Usage:
    spark-submit extract_to_staging.py --logical-date 2026-04-22

Reads:
  * MSSQL ``dbo.transactions``
  * CSV  ``/opt/data/raw/customers.csv``
  * CSV  ``/opt/data/raw/branches.csv``

Writes parquet partitions under::

    {staging_root}/transactions/dt=YYYY-MM-DD/
    {staging_root}/customers/
    {staging_root}/branches/
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

# Allow importing sibling packages when run via spark-submit.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from spark_jobs.common.io import read_csv_with_header, read_mssql, write_parquet  # noqa: E402
from spark_jobs.common.spark_session import build_spark  # noqa: E402


def main(logical_date: str, staging_root: str) -> None:
    spark = build_spark("goaml_extract_to_staging")
    try:
        mssql_url = (
            f"jdbc:sqlserver://{os.environ['MSSQL_HOST']}:{os.environ['MSSQL_PORT']};"
            f"databaseName={os.environ['MSSQL_DB']};encrypt=false;trustServerCertificate=true"
        )
        transactions = read_mssql(
            spark,
            url=mssql_url,
            table="dbo.transactions",
            user=os.environ["MSSQL_USER"],
            password=os.environ["MSSQL_PASSWORD"],
        )
        # Scope to logical_date so the staging partition is deterministic.
        transactions = transactions.where(f"transaction_date = DATE('{logical_date}')")

        customers = read_csv_with_header(spark, "/opt/data/raw/customers.csv")
        branches = read_csv_with_header(spark, "/opt/data/raw/branches.csv")

        write_parquet(transactions, f"{staging_root}/transactions/dt={logical_date}")
        write_parquet(customers, f"{staging_root}/customers")
        write_parquet(branches, f"{staging_root}/branches")

        print(
            f"[extract_to_staging] logical_date={logical_date} "
            f"transactions={transactions.count()}"
        )
    finally:
        spark.stop()


def _parse_args(argv: list[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--logical-date", required=True)
    p.add_argument("--staging-root", default="/opt/data/staging")
    return p.parse_args(argv)


if __name__ == "__main__":
    args = _parse_args(sys.argv[1:])
    main(args.logical_date, args.staging_root)
