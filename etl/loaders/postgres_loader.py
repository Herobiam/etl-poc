"""Idempotent Postgres loader for the curated CTR parquet dataset.

Strategy (delete-then-insert by ``logical_date``) makes re-runs safe:

1. ``DELETE FROM reporting.ctr_reportable WHERE logical_date = :d``
2. Bulk insert the curated parquet partition for that same date.

Parquet is read via pyarrow so we don't need Spark at load time.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

try:  # pragma: no cover - optional at unit-test time
    import pyarrow.parquet as pq
except ImportError:  # pragma: no cover
    pq = None


TARGET_TABLE = "reporting.ctr_reportable"

TARGET_COLUMNS: Sequence[str] = (
    "transaction_id",
    "logical_date",
    "customer_id",
    "customer_name",
    "branch_id",
    "branch_name",
    "country_code",
    "transaction_date",
    "amount_original",
    "currency_original",
    "amount_nad",
    "transaction_type",
    "channel",
)


@dataclass
class LoadResult:
    deleted: int
    inserted: int


def iter_parquet_rows(partition_dir: str | Path) -> Iterator[dict]:
    """Yield dict rows from every parquet file under ``partition_dir``."""
    if pq is None:  # pragma: no cover
        raise RuntimeError("pyarrow is required to read parquet partitions")
    partition_path = Path(partition_dir)
    for file in sorted(partition_path.glob("*.parquet")):
        table = pq.read_table(file)
        for batch in table.to_batches():
            columns = {
                name: batch.column(i).to_pylist() for i, name in enumerate(batch.schema.names)
            }
            for i in range(batch.num_rows):
                yield {name: columns[name][i] for name in columns}


def load_rows(
    cursor,
    logical_date: str,
    rows: Iterable[dict],
    *,
    batch_size: int = 1000,
) -> LoadResult:
    """Delete existing rows for ``logical_date`` then insert ``rows``.

    ``cursor`` is any DB-API cursor that supports ``executemany`` with ``%s``
    placeholders (i.e. psycopg2). The caller owns the connection + commit.
    """
    cursor.execute(
        f"DELETE FROM {TARGET_TABLE} WHERE logical_date = %s",
        (logical_date,),
    )
    deleted = cursor.rowcount or 0

    placeholders = ", ".join(["%s"] * len(TARGET_COLUMNS))
    insert_sql = f"INSERT INTO {TARGET_TABLE} ({', '.join(TARGET_COLUMNS)}) VALUES ({placeholders})"

    inserted = 0
    batch: list[tuple] = []
    for row in rows:
        batch.append(tuple(row.get(col) for col in TARGET_COLUMNS))
        if len(batch) >= batch_size:
            cursor.executemany(insert_sql, batch)
            inserted += len(batch)
            batch.clear()
    if batch:
        cursor.executemany(insert_sql, batch)
        inserted += len(batch)

    return LoadResult(deleted=deleted, inserted=inserted)


def load_parquet_partition(
    conn,
    logical_date: str,
    partition_dir: str | Path,
) -> LoadResult:
    """Convenience wrapper: load one curated parquet partition.

    Uses a single transaction. On any error the caller's ``conn`` is rolled
    back by psycopg2's context-manager semantics if used as ``with conn:``.
    """
    with conn.cursor() as cur:
        result = load_rows(cur, logical_date, iter_parquet_rows(partition_dir))
    conn.commit()
    return result
