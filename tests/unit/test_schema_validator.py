import pytest

from etl.validators.schema_validator import (
    SchemaDriftError,
    compare_schema,
    validate_all,
)


def test_compare_schema_happy_path():
    result = compare_schema(
        "transactions",
        expected={"id": "bigint", "amount": "decimal"},
        actual={"id": "int", "amount": "numeric"},
    )
    assert result.ok is True
    assert result.missing == []
    assert result.type_mismatches == []


def test_compare_schema_detects_missing_and_unexpected():
    result = compare_schema(
        "transactions",
        expected={"id": "int", "amount": "decimal"},
        actual={"id": "int", "currency": "string"},
    )
    assert result.ok is False
    assert result.missing == ["amount"]
    assert result.unexpected == ["currency"]


def test_compare_schema_detects_type_drift():
    result = compare_schema(
        "transactions",
        expected={"id": "int", "amount": "decimal"},
        actual={"id": "int", "amount": "string"},
    )
    assert result.ok is False
    assert ("amount", "decimal", "string") in result.type_mismatches


def test_validate_all_raises_on_drift(tmp_path):
    csv_file = tmp_path / "c.csv"
    csv_file.write_text("a,b\n1,2\n")

    schemas = {
        "tx": {
            "source_type": "mssql",
            "table": "dbo.transactions",
            "columns": {"id": "int"},
        },
    }

    def bad_introspector(_db, _table):
        return {"id": "string"}  # type drift

    with pytest.raises(SchemaDriftError):
        validate_all(schemas, mssql_introspector=bad_introspector)


def test_validate_all_accepts_matching(tmp_path):
    csv_file = tmp_path / "c.csv"
    csv_file.write_text("customer_id,full_name\n1,Alice\n")

    schemas = {
        "customers": {
            "source_type": "csv",
            "path": str(csv_file),
            "columns": {"customer_id": "int", "full_name": "string"},
        },
    }
    results = validate_all(schemas, mssql_introspector=lambda *_: {})
    assert all(r.ok for r in results)
