"""Tests for banking ingestion metadata."""

from graphlib import CycleError

import pytest

from ingestion.metadata_registry import MetadataRegistry


@pytest.fixture
def registry():
    return MetadataRegistry()


def test_registry_initialization(registry):
    assert registry.validate() is True


def test_entity_count(registry):
    assert len(registry.list_sources()) == 8


def test_contract_coverage(registry):
    assert set(registry.list_sources()) == set(registry.contracts)


def test_reference_source(registry):
    assert registry.get_source("branches")["system"] == ("banking_reference_data")


def test_transaction_metadata(registry):
    source = registry.get_source("transactions")
    assert source["primary_key"] == ["transaction_id"]
    assert source["ingestion_type"] == "streaming"


def test_full_target_table(registry):
    assert (
        registry.get_source("accounts")["full_target_table"]
        == "bankops.bronze.accounts"
    )


def test_jsonl_normalization(registry):
    assert registry.get_source("transactions")["manifest_format"] == "jsonl"


def test_csv_normalization(registry):
    assert registry.get_source("customers")["manifest_format"] == "csv"


@pytest.mark.parametrize(
    ("strategy", "expected"),
    [
        ("batch", 4),
        ("incremental", 1),
        ("streaming", 2),
        ("cdc", 1),
    ],
)
def test_strategy_counts(registry, strategy, expected):
    assert len(registry.get_sources_by_type(strategy)) == expected


def test_unknown_source(registry):
    with pytest.raises(KeyError, match="Unknown source"):
        registry.get_source("unknown")


def test_defensive_copy(registry):
    source = registry.get_source("customers")
    source["format"] = "invalid"

    assert registry.get_source("customers")["format"] == "csv"


def test_dependency_layers(registry):
    assert registry.get_execution_layers() == [
        ["branches", "customers"],
        ["accounts", "customer_changes", "loans"],
        ["card_payments", "transactions"],
        ["settlements"],
    ]


def test_execution_plan(registry):
    plan = registry.get_execution_plan()

    assert len(plan) == 8

    positions = {item["entity"]: index for index, item in enumerate(plan)}

    for item in plan:
        for dependency in item["dependencies"]:
            assert positions[dependency] < positions[item["entity"]]


def test_duplicate_source(registry):
    registry.source_config.append(registry.source_config[0].copy())

    with pytest.raises(ValueError, match="Duplicate source"):
        registry._build_registry()


def test_missing_contract(registry):
    registry.contracts.pop("customers")

    with pytest.raises(ValueError, match="coverage mismatch"):
        registry.validate()


def test_invalid_format(registry):
    registry.sources["customers"]["format"] = "xml"

    with pytest.raises(ValueError, match="Unsupported format"):
        registry.validate()


def test_invalid_ingestion_type(registry):
    registry.sources["customers"]["ingestion_type"] = "invalid"

    with pytest.raises(ValueError, match="Unsupported ingestion type"):
        registry.validate()


def test_invalid_target(registry):
    registry.sources["customers"]["target_table"] = "gold.customers"

    with pytest.raises(ValueError, match="Invalid target table"):
        registry.validate()


def test_invalid_primary_key(registry):
    registry.sources["customers"]["primary_key"] = ["wrong_key"]

    with pytest.raises(ValueError, match="Primary key mismatch"):
        registry.validate()


def test_missing_watermark(registry):
    registry.sources["accounts"].pop("watermark_column")

    with pytest.raises(ValueError, match="Missing watermark_column"):
        registry.validate()


def test_missing_event_time(registry):
    registry.sources["transactions"].pop("event_time_column")

    with pytest.raises(ValueError, match="Missing event_time_column"):
        registry.validate()


def test_invalid_metadata_column(registry):
    registry.sources["accounts"]["watermark_column"] = "unknown"

    with pytest.raises(ValueError, match="Unknown metadata column"):
        registry.validate()


def test_invalid_cdc_business_key(registry):
    registry.sources["customer_changes"]["business_key"] = ["event_id"]

    with pytest.raises(ValueError, match="CDC business key mismatch"):
        registry.validate()


def test_unknown_dependency(registry):
    registry.sources["accounts"]["dependencies"].append("unknown")

    with pytest.raises(ValueError, match="Unknown dependency"):
        registry.validate()


def test_circular_dependency(registry):
    registry.dependencies["branches"] = ["accounts"]

    with pytest.raises(CycleError):
        registry.validate()


def test_synthetic_policy(registry):
    registry.config["synthetic_only"] = False

    with pytest.raises(ValueError, match="Only synthetic data"):
        registry.validate()


def test_overwrite_policy(registry):
    registry.config["execution"]["allow_overwrite"] = True

    with pytest.raises(ValueError, match="Overwrite is not permitted"):
        registry.validate()


def test_delete_policy(registry):
    registry.config["execution"]["allow_delete"] = True

    with pytest.raises(ValueError, match="Deletion is not permitted"):
        registry.validate()


def test_landing_root_mismatch(registry):
    registry.config["landing"]["root_path"] = "/invalid"

    with pytest.raises(ValueError, match="Landing root"):
        registry.validate()
