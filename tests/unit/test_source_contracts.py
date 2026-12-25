"""Test ingestion metadata and contract consistency."""

import pytest

from configs.loader import load_sources_config
from validation.validate_contracts import load_contract
from validation.validate_sources import validate_source_contracts


@pytest.fixture
def sources():
    return load_sources_config()


@pytest.fixture
def contract():
    return load_contract()


def get_source(sources, name):
    """Find a configured source by name."""
    return next(source for source in sources if source["name"] == name)


def test_valid_source_contracts(sources, contract):
    assert validate_source_contracts(sources, contract) == []


def test_source_count(sources):
    assert len(sources) == 7


def test_cdc_event_primary_key(sources):
    source = get_source(sources, "customer_changes")

    assert source["primary_key"] == ["event_id"]


def test_cdc_business_key(sources):
    source = get_source(sources, "customer_changes")

    assert source["business_key"] == ["customer_id"]


def test_cdc_sequence_column(sources):
    source = get_source(sources, "customer_changes")

    assert source["sequence_column"] == "event_sequence"


def test_primary_key_mismatch(sources, contract):
    source = get_source(sources, "transactions")
    source["primary_key"] = ["account_id"]

    errors = validate_source_contracts(sources, contract)

    assert "transactions: primary key mismatch" in errors


def test_invalid_watermark(sources, contract):
    source = get_source(sources, "accounts")
    source["watermark_column"] = "unknown_column"

    errors = validate_source_contracts(sources, contract)

    assert any("invalid watermark_column" in e for e in errors)


def test_invalid_event_time(sources, contract):
    source = get_source(sources, "transactions")
    source["event_time_column"] = "amount_pence"

    errors = validate_source_contracts(sources, contract)

    assert any("must be timestamp" in e for e in errors)


def test_invalid_cdc_business_key(sources, contract):
    source = get_source(sources, "customer_changes")
    source["business_key"] = ["event_id"]

    errors = validate_source_contracts(sources, contract)

    assert "customer_changes: business key mismatch" in errors


def test_invalid_cdc_sequence(sources, contract):
    source = get_source(sources, "customer_changes")
    source["sequence_column"] = "event_id"

    errors = validate_source_contracts(sources, contract)

    assert "customer_changes: sequence column mismatch" in errors


def test_invalid_target_table(sources, contract):
    source = get_source(sources, "customers")
    source["target_table"] = "gold.customers"

    errors = validate_source_contracts(sources, contract)

    assert "customers: target table mismatch" in errors


def test_invalid_source_format(sources, contract):
    source = get_source(sources, "customers")
    source["format"] = "parquet"

    errors = validate_source_contracts(sources, contract)

    assert "customers: source format mismatch" in errors


def test_missing_entity_contract(sources, contract):
    del contract["entities"]["customers"]

    errors = validate_source_contracts(sources, contract)

    assert "customers: missing entity contract" in errors
