import pytest

from etl.transformations.ctr_rules import (
    apply_ctr_rule_py,
    is_reportable,
    normalise_to_nad,
)

FX = {"NAD": 1.0, "EUR": 0.80, "KES": 130.0}
ELIGIBLE = ("CASH_DEPOSIT", "CASH_WITHDRAWAL")


class TestNormaliseToNad:
    def test_nad_is_identity(self):
        assert normalise_to_nad(250.0, "NAD", FX) == 250.0

    def test_eur_converted(self):
        # 800 EUR / 0.80 = 1000 NAD
        assert normalise_to_nad(800.0, "EUR", FX) == 1000.0

    def test_unknown_currency_raises(self):
        with pytest.raises(KeyError):
            normalise_to_nad(100.0, "XYZ", FX)

    def test_non_positive_rate_raises(self):
        with pytest.raises(ValueError):
            normalise_to_nad(100.0, "EUR", {"NAD": 1.0, "EUR": 0.0})


class TestIsReportable:
    def test_below_threshold_rejected(self):
        row = {"amount": 50000, "currency": "NAD", "transaction_type": "CASH_DEPOSIT"}
        assert is_reportable(row, 100000, ELIGIBLE, FX) is False

    def test_exactly_threshold_accepted(self):
        row = {"amount": 100000, "currency": "NAD", "transaction_type": "CASH_DEPOSIT"}
        assert is_reportable(row, 100000, ELIGIBLE, FX) is True

    def test_wire_transfer_rejected_even_if_large(self):
        row = {"amount": 5_000_000, "currency": "NAD", "transaction_type": "WIRE"}
        assert is_reportable(row, 100000, ELIGIBLE, FX) is False

    def test_fx_conversion_pushes_row_above_threshold(self):
        # 13,000,001 KES / 130 = 100,000.01 NAD -> reportable
        row = {"amount": 13_000_001, "currency": "KES", "transaction_type": "CASH_WITHDRAWAL"}
        assert is_reportable(row, 100000, ELIGIBLE, FX) is True


class TestApplyCtrRulePy:
    def test_filters_and_enriches(self):
        rows = [
            {
                "transaction_id": 1,
                "amount": 100000,
                "currency": "NAD",
                "transaction_type": "CASH_DEPOSIT",
            },
            {
                "transaction_id": 2,
                "amount": 99999,
                "currency": "NAD",
                "transaction_type": "CASH_DEPOSIT",
            },
            {"transaction_id": 3, "amount": 200000, "currency": "NAD", "transaction_type": "WIRE"},
            {
                "transaction_id": 4,
                "amount": 80000,
                "currency": "EUR",
                "transaction_type": "CASH_WITHDRAWAL",
            },
        ]
        out = apply_ctr_rule_py(rows, 100000, ELIGIBLE, FX)
        ids = sorted(r["transaction_id"] for r in out)
        assert ids == [1, 4]
        # amount_nad enrichment
        by_id = {r["transaction_id"]: r for r in out}
        assert by_id[1]["amount_nad"] == 100000.0
        assert by_id[4]["amount_nad"] == 100000.0  # 80,000 EUR / 0.80

    def test_empty_input(self):
        assert apply_ctr_rule_py([], 100000, ELIGIBLE, FX) == []
