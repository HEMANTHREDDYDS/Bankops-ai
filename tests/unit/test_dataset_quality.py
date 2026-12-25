"""Tests for unified dataset quality validation."""

from copy import deepcopy

import pytest

from data_generator.pipeline import generate_dataset
from data_generator.quality.validate_dataset import (
    validate_dataset,
)


@pytest.fixture(scope="module")
def dataset():
    return generate_dataset("development")


@pytest.fixture(scope="module")
def report(dataset):
    return validate_dataset(dataset)


def test_quality_gate_passes(report):
    assert report["status"] == "PASS"


def test_quality_score(report):
    assert report["quality_score"] == 100.0


def test_all_checks_pass(report):
    assert report["passed_checks"] == report["total_checks"]
    assert report["failed_checks"] == 0


def test_expected_check_count(report):
    assert report["total_checks"] == 10


def test_all_records_validated(report):
    assert report["total_records"] == report["validated_records"]


def test_no_data_quality_issues(report):
    assert report["issues"] == []


def test_operational_incidents_are_separate(report):
    assert report["operational_monitoring"]["total_issues"] > 0
    assert report["status"] == "PASS"


def test_customer_state_reconstructed(report):
    assert report["current_customer_count"] is not None
    assert report["current_customer_count"] > 0


def test_missing_entity_detected(dataset):
    corrupted = deepcopy(dataset)

    del corrupted["datasets"]["loans"]

    result = validate_dataset(corrupted)

    assert result["status"] == "FAIL"


def test_missing_record_detected(dataset):
    corrupted = deepcopy(dataset)

    corrupted["datasets"]["transactions"].pop()

    result = validate_dataset(corrupted)

    assert result["status"] == "FAIL"


def test_duplicate_primary_key_detected(dataset):
    corrupted = deepcopy(dataset)

    records = corrupted["datasets"]["transactions"]

    records[1] = records[0].model_copy(deep=True)

    result = validate_dataset(corrupted)

    assert result["status"] == "FAIL"


def test_orphan_account_detected(dataset):
    corrupted = deepcopy(dataset)

    record = corrupted["datasets"]["transactions"][0]

    corrupted["datasets"]["transactions"][0] = record.model_copy(
        update={"account_id": "UNKNOWN_ACCOUNT"}
    )

    result = validate_dataset(corrupted)

    assert result["status"] == "FAIL"


def test_invalid_amount_detected(dataset):
    corrupted = deepcopy(dataset)

    record = corrupted["datasets"]["transactions"][0]

    corrupted["datasets"]["transactions"][0] = record.model_copy(
        update={"amount_pence": -100}
    )

    result = validate_dataset(corrupted)

    assert result["status"] == "FAIL"


def test_invalid_settlement_detected(dataset):
    corrupted = deepcopy(dataset)

    record = corrupted["datasets"]["settlements"][0]

    corrupted["datasets"]["settlements"][0] = record.model_copy(
        update={
            "gross_amount_pence": (record.gross_amount_pence + 100),
            "net_amount_pence": (record.net_amount_pence + 100),
        }
    )

    result = validate_dataset(corrupted)

    assert result["status"] == "FAIL"


def test_duplicate_cdc_detected(dataset):
    corrupted = deepcopy(dataset)

    events = corrupted["datasets"]["customer_changes"]

    events.insert(1, events[0].model_copy(deep=True))

    result = validate_dataset(corrupted)

    assert result["status"] == "FAIL"


def test_out_of_order_cdc_detected(dataset):
    corrupted = deepcopy(dataset)

    corrupted["datasets"]["customer_changes"].reverse()

    result = validate_dataset(corrupted)

    assert result["status"] == "FAIL"


def test_failed_quality_score(dataset):
    corrupted = deepcopy(dataset)

    del corrupted["datasets"]["loans"]

    result = validate_dataset(corrupted)

    assert result["quality_score"] < 100.0
    assert result["failed_checks"] > 0
