"""Opt-in end-to-end test: requires ``make up`` + ``make trigger-dag``.

Run with::

    pytest -m integration tests/integration

It verifies that the target table contains only rows >= the CTR threshold.
"""

from __future__ import annotations

import os

import pytest

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def conn():
    psycopg2 = pytest.importorskip("psycopg2")
    c = psycopg2.connect(
        host=os.environ.get("DWH_DB_HOST", "localhost"),
        port=int(os.environ.get("DWH_DB_PORT", "5433")),
        user=os.environ.get("DWH_DB_USER", "dwh"),
        password=os.environ.get("DWH_DB_PASSWORD", "dwh"),
        dbname=os.environ.get("DWH_DB_NAME", "goaml"),
    )
    yield c
    c.close()


def test_no_rows_below_threshold(conn):
    threshold = float(os.environ.get("CTR_THRESHOLD", "100000"))
    with conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*) FROM reporting.ctr_reportable WHERE amount_nad < %s",
            (threshold,),
        )
        assert cur.fetchone()[0] == 0


def test_reportable_rows_exist(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM reporting.ctr_reportable")
        assert cur.fetchone()[0] > 0
