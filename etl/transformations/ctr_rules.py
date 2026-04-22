"""CTR (Cash Transaction Report) business rules.

These functions are pure and work on either a ``pyspark.sql.DataFrame`` or a
``list[dict]`` so they can be unit-tested without a running Spark cluster.
The Spark job imports ``apply_ctr_rule`` and the helpers below directly.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping


def normalise_to_nad(amount: float, currency: str, fx_rates: Mapping[str, float]) -> float:
    """Convert ``amount`` in ``currency`` to NAD using ``fx_rates``.

    ``fx_rates`` follows the mock API convention: units of ``currency`` per 1 NAD.
    Raises ``KeyError`` if the currency is missing, so that unknown currencies
    surface as an error rather than silently skipping rows.
    """
    if currency == "NAD":
        return round(float(amount), 2)
    rate = fx_rates[currency]
    if rate <= 0:
        raise ValueError(f"Non-positive FX rate for {currency}: {rate}")
    return round(float(amount) / rate, 2)


def is_reportable(
    row: Mapping,
    threshold_nad: float,
    eligible_types: Iterable[str],
    fx_rates: Mapping[str, float],
) -> bool:
    """Return True if the transaction must be reported as a CTR."""
    if row["transaction_type"] not in set(eligible_types):
        return False
    amount_nad = normalise_to_nad(row["amount"], row["currency"], fx_rates)
    return amount_nad >= threshold_nad


def apply_ctr_rule_py(
    rows: Iterable[Mapping],
    threshold_nad: float,
    eligible_types: Iterable[str],
    fx_rates: Mapping[str, float],
) -> list[dict]:
    """Pure-Python variant used by unit tests.

    Enriches each reportable row with ``amount_nad`` and drops the rest.
    """
    eligible = set(eligible_types)
    out: list[dict] = []
    for row in rows:
        if row["transaction_type"] not in eligible:
            continue
        amount_nad = normalise_to_nad(row["amount"], row["currency"], fx_rates)
        if amount_nad < threshold_nad:
            continue
        enriched = dict(row)
        enriched["amount_nad"] = amount_nad
        out.append(enriched)
    return out
