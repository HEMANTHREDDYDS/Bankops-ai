"""Tests for unified banking dataset generation."""

import pytest

from data_generator.pipeline import generate_dataset
from models.banking import MODEL_REGISTRY


@pytest.fixture(scope="module")
def result():
    return generate_dataset("development")


def test_all_entities_generated(result):
    assert set(result["datasets"]) == set(MODEL_REGISTRY)


def test_branch_count(result):
    assert len(result["datasets"]["branches"]) == 20


def test_customer_count(result):
    assert len(result["datasets"]["customers"]) == 1000


def test_account_count(result):
    assert len(result["datasets"]["accounts"]) == 2000


def test_transaction_count(result):
    assert len(result["datasets"]["transactions"]) == 10000


def test_card_payment_count(result):
    assert len(result["datasets"]["card_payments"]) == 5000


def test_loan_count(result):
    assert len(result["datasets"]["loans"]) == 500


def test_settlements_generated(result):
    assert result["datasets"]["settlements"]


def test_cdc_generated(result):
    assert result["datasets"]["customer_changes"]


def test_total_record_count(result):
    assert result["metadata"]["total_records"] == sum(
        len(records) for records in result["datasets"].values()
    )


def test_synthetic_only(result):
    assert result["metadata"]["synthetic_only"] is True


def test_generation_seed(result):
    assert result["metadata"]["seed"] == 42


def test_generation_timings(result):
    timings = result["metadata"]["entity_generation_seconds"]

    assert set(timings) == set(result["datasets"])

    assert all(duration >= 0 for duration in timings.values())


def test_model_types(result):
    for entity, records in result["datasets"].items():
        assert all(isinstance(record, MODEL_REGISTRY[entity]) for record in records)


def test_reproducibility(result):
    second = generate_dataset("development")

    assert result["datasets"] == second["datasets"]
