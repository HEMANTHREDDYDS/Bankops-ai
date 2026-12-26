"""Tests for dynamic banking schema resolution."""

import pytest

from ingestion.schema_resolver import (
    resolve_all_schemas,
    resolve_schema,
)


def test_schema_coverage():
    assert len(resolve_all_schemas()) == 8


def test_transaction_schema():
    schema = resolve_schema("transactions")
    assert "`amount_pence` BIGINT" in schema
    assert "`transaction_timestamp` TIMESTAMP" in schema


def test_customer_date():
    assert "`date_of_birth` DATE" in resolve_schema("customers")


def test_loan_integer():
    assert "`term_months` INT" in resolve_schema("loans")


def test_nested_cdc_schema():
    schema = resolve_schema("customer_changes")
    assert "`before` STRUCT<" in schema
    assert "`after` STRUCT<" in schema
    assert "`date_of_birth`: DATE" in schema


def test_unknown_entity():
    with pytest.raises(KeyError, match="Unknown entity"):
        resolve_schema("unknown")


def test_invalid_type():
    contract = {"entities": {"example": {"fields": {"field": "unsupported"}}}}

    with pytest.raises(KeyError):
        resolve_schema("example", contract)


def test_invalid_identifier():
    contract = {"entities": {"example": {"fields": {"invalid field": "string"}}}}

    with pytest.raises(ValueError, match="Invalid SQL identifier"):
        resolve_schema("example", contract)
