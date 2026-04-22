"""Bootstrap Airflow Connections from environment variables.

Run once by the `airflow-init` service. Idempotent: existing connections
with the same conn_id are replaced.
"""

from __future__ import annotations

import os

from airflow import settings
from airflow.models import Connection


def _upsert(conn: Connection) -> None:
    session = settings.Session()
    try:
        existing = session.query(Connection).filter_by(conn_id=conn.conn_id).first()
        if existing:
            session.delete(existing)
            session.commit()
        session.add(conn)
        session.commit()
        print(f"[bootstrap] Upserted connection: {conn.conn_id}")
    finally:
        session.close()


def main() -> None:
    _upsert(
        Connection(
            conn_id="mssql_src",
            conn_type="mssql",
            host=os.environ["MSSQL_HOST"],
            login=os.environ["MSSQL_USER"],
            password=os.environ["MSSQL_PASSWORD"],
            schema=os.environ["MSSQL_DB"],
            port=int(os.environ["MSSQL_PORT"]),
        )
    )
    _upsert(
        Connection(
            conn_id="postgres_dwh",
            conn_type="postgres",
            host=os.environ["DWH_DB_HOST"],
            login=os.environ["DWH_DB_USER"],
            password=os.environ["DWH_DB_PASSWORD"],
            schema=os.environ["DWH_DB_NAME"],
            port=int(os.environ["DWH_DB_PORT"]),
        )
    )
    _upsert(
        Connection(
            conn_id="spark_default",
            conn_type="spark",
            host="spark://spark-master",
            port=7077,
            extra='{"deploy-mode": "client"}',
        )
    )
    _upsert(
        Connection(
            conn_id="reference_api",
            conn_type="http",
            host="http://mock-api:8000",
        )
    )


if __name__ == "__main__":
    main()
