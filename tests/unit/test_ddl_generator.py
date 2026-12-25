"""Test metadata-driven Delta table generation."""

import pytest

from schema_tools.generate_ddl import (
    build_customer_struct,
    generate_all_ddl,
    generate_table_ddl,
    quote_identifier,
    resolve_sql_type,
)
from validation.validate_contracts import load_contract


@pytest.fixture
def contract():
    return load_contract()


def test_generate_eight_tables(contract):
    ddl = generate_all_ddl(contract)

    assert ddl.count("CREATE TABLE IF NOT EXISTS") == 8


def test_all_tables_use_delta(contract):
    ddl = generate_all_ddl(contract)

    assert ddl.count("USING DELTA") == 8


def test_financial_amount_bigint(contract):
    definition = contract["entities"]["transactions"]

    ddl = generate_table_ddl(
        "transactions",
        definition,
        contract,
    )

    assert "`amount_pence` BIGINT" in ddl


def test_timestamp_mapping(contract):
    assert (
        resolve_sql_type(
            "transactions",
            "transaction_timestamp",
            "timestamp",
            contract,
        )
        == "TIMESTAMP"
    )


def test_nested_customer_struct(contract):
    struct = build_customer_struct(contract)

    assert struct.startswith("STRUCT<")
    assert "`customer_id`: STRING" in struct
    assert "`date_of_birth`: DATE" in struct


def test_cdc_before_after_structs(contract):
    definition = contract["entities"]["customer_changes"]

    ddl = generate_table_ddl(
        "customer_changes",
        definition,
        contract,
    )

    assert "`before` STRUCT<" in ddl
    assert "`after` STRUCT<" in ddl


def test_invalid_identifier():
    with pytest.raises(ValueError):
        quote_identifier("invalid;identifier")


def test_unsupported_object(contract):
    with pytest.raises(ValueError):
        resolve_sql_type(
            "transactions",
            "unknown",
            "object",
            contract,
        )


def test_non_destructive_ddl(contract):
    ddl = generate_all_ddl(contract).upper()

    assert "DROP TABLE" not in ddl
    assert "CREATE OR REPLACE" not in ddl
    assert "TRUNCATE TABLE" not in ddl


def test_deterministic_generation(contract):
    assert generate_all_ddl(contract) == generate_all_ddl(contract)
