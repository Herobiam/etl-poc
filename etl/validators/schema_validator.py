"""Schema drift validator.

Compares the actual columns of each source against the declared contract in
``config/schemas.yml`` and raises ``SchemaDriftError`` if they differ.

The validator does not care about column *order*, only presence. Dtype
compatibility is checked with a permissive family mapping so that minor
differences (e.g. ``int`` vs ``bigint``) don't cause false positives.
"""

from __future__ import annotations

import csv
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path


class SchemaDriftError(RuntimeError):
    """Raised when an actual source schema does not match the contract."""


# Families of logically-equivalent types.
_TYPE_FAMILIES: dict[str, set[str]] = {
    "integer": {"int", "integer", "bigint", "smallint", "tinyint"},
    "decimal": {"decimal", "numeric", "float", "double", "real", "money"},
    "string": {"string", "varchar", "nvarchar", "char", "nchar", "text"},
    "date": {"date"},
    "timestamp": {"timestamp", "datetime", "datetime2", "timestamptz"},
    "boolean": {"bool", "boolean", "bit"},
}


def _family(dtype: str) -> str:
    dtype_lc = dtype.lower().split("(", 1)[0].strip()
    for fam, members in _TYPE_FAMILIES.items():
        if dtype_lc in members:
            return fam
    return dtype_lc


@dataclass
class ValidationResult:
    source: str
    ok: bool
    missing: list[str] = field(default_factory=list)
    unexpected: list[str] = field(default_factory=list)
    type_mismatches: list[tuple[str, str, str]] = field(default_factory=list)

    def as_message(self) -> str:
        parts = [f"source={self.source}"]
        if self.missing:
            parts.append(f"missing={self.missing}")
        if self.unexpected:
            parts.append(f"unexpected={self.unexpected}")
        if self.type_mismatches:
            parts.append(f"type_mismatches={self.type_mismatches}")
        return "; ".join(parts)


def compare_schema(
    source: str,
    expected: Mapping[str, str],
    actual: Mapping[str, str],
) -> ValidationResult:
    expected_cols = set(expected)
    actual_cols = set(actual)
    missing = sorted(expected_cols - actual_cols)
    unexpected = sorted(actual_cols - expected_cols)
    mismatches: list[tuple[str, str, str]] = []
    for col in sorted(expected_cols & actual_cols):
        if _family(expected[col]) != _family(actual[col]):
            mismatches.append((col, expected[col], actual[col]))
    return ValidationResult(
        source=source,
        ok=not (missing or unexpected or mismatches),
        missing=missing,
        unexpected=unexpected,
        type_mismatches=mismatches,
    )


def read_csv_schema(path: str | Path) -> dict[str, str]:
    """Introspect a CSV header, returning columns as ``string`` (type is opaque from a CSV)."""
    with Path(path).open("r", encoding="utf-8", newline="") as fh:
        reader = csv.reader(fh)
        header = next(reader, [])
    return {col: "string" for col in header}


def validate_all(
    schemas: Mapping[str, Mapping],
    mssql_introspector: Callable[[str, str], dict[str, str]],
    csv_reader: Callable[[str], dict[str, str]] = read_csv_schema,
) -> list[ValidationResult]:
    """Validate every source declared in ``schemas``.

    ``mssql_introspector`` is a callable ``(database, table) -> {col: dtype}``
    injected so the validator stays decoupled from any DB client.
    """
    results: list[ValidationResult] = []
    for name, spec in schemas.items():
        source_type = spec["source_type"]
        expected = {k: v for k, v in spec["columns"].items()}

        if source_type == "mssql":
            db_table = spec["table"]  # e.g. "dbo.transactions"
            actual = mssql_introspector(spec.get("database", ""), db_table)
            # CSV columns declared as int/date should be treated loosely
            # because CSV has no schema; only applied here for DB source.
            results.append(compare_schema(name, expected, actual))
        elif source_type == "csv":
            actual = csv_reader(spec["path"])
            # CSVs: only check column *presence*, ignore types.
            expected_str = {k: "string" for k in expected}
            results.append(compare_schema(name, expected_str, actual))
        else:
            raise ValueError(f"Unknown source_type for {name}: {source_type}")

    failures = [r for r in results if not r.ok]
    if failures:
        raise SchemaDriftError(
            "Schema drift detected: " + " | ".join(r.as_message() for r in failures)
        )
    return results
