from etl.loaders.postgres_loader import TARGET_COLUMNS, load_rows


class FakeCursor:
    def __init__(self):
        self.executed: list[tuple[str, tuple]] = []
        self.many: list[tuple[str, list]] = []
        self.rowcount = 0

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if sql.startswith("DELETE"):
            self.rowcount = 3  # pretend 3 stale rows

    def executemany(self, sql, seq):
        self.many.append((sql, list(seq)))


def _row(tx_id: int) -> dict:
    return {
        "transaction_id": tx_id,
        "logical_date": "2026-04-22",
        "customer_id": 1000 + tx_id,
        "customer_name": "Alice",
        "branch_id": 1,
        "branch_name": "Nairobi CBD",
        "country_code": "KE",
        "transaction_date": "2026-04-22",
        "amount_original": 150000,
        "currency_original": "NAD",
        "amount_nad": 150000,
        "transaction_type": "CASH_DEPOSIT",
        "channel": "BRANCH",
    }


def test_load_rows_deletes_then_inserts_in_batches():
    cur = FakeCursor()
    rows = [_row(i) for i in range(2500)]

    result = load_rows(cur, "2026-04-22", rows, batch_size=1000)

    # DELETE issued first with logical_date
    assert cur.executed[0][0].startswith("DELETE FROM reporting.ctr_reportable")
    assert cur.executed[0][1] == ("2026-04-22",)
    assert result.deleted == 3

    # Inserts batched
    total_inserted = sum(len(batch) for _, batch in cur.many)
    assert total_inserted == 2500
    assert result.inserted == 2500

    # Each tuple has the right column count in the right order
    _, first_batch = cur.many[0]
    assert len(first_batch[0]) == len(TARGET_COLUMNS)


def test_load_rows_handles_empty_input():
    cur = FakeCursor()
    result = load_rows(cur, "2026-04-22", iter([]))
    assert result.inserted == 0
    assert cur.many == []
