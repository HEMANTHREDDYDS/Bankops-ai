"""Tests for synthetic card payment generation."""

from datetime import timedelta

import pytest

from data_generator.context import GenerationContext
from data_generator.generators.accounts import generate_accounts
from data_generator.generators.branches import generate_branches
from data_generator.generators.card_payments import (
    generate_card_payments,
    generate_merchant_registry,
    validate_payment_settings,
)
from data_generator.generators.customers import generate_customers
from models.banking import CardPayment
from validation.business_rules import validate_card_payment
from validation.referential_integrity import validate_integrity


@pytest.fixture(scope="module")
def dataset():

    context = GenerationContext()

    branches = generate_branches(context)
    customers = generate_customers(context)

    accounts = generate_accounts(
        context,
        customers,
        branches,
    )

    payments = generate_card_payments(
        context,
        accounts,
    )

    return branches, customers, accounts, payments


def test_payment_count(dataset):
    assert len(dataset[3]) == 5000


def test_payment_model_types(dataset):
    assert all(isinstance(p, CardPayment) for p in dataset[3])


def test_unique_payment_ids(dataset):
    payments = dataset[3]

    assert len({p.payment_id for p in payments}) == len(payments)


def test_payment_identifier(dataset):
    assert dataset[3][0].payment_id == "PAY00000001"


def test_valid_account_references(dataset):
    account_ids = {a.account_id for a in dataset[2]}

    assert all(p.account_id in account_ids for p in dataset[3])


def test_positive_integer_amounts(dataset):
    assert all(type(p.amount_pence) is int and p.amount_pence > 0 for p in dataset[3])


def test_payment_currency(dataset):
    assert all(p.currency == "GBP" for p in dataset[3])


def test_valid_payment_status(dataset):
    assert all(
        p.payment_status
        in {
            "APPROVED",
            "DECLINED",
            "PENDING",
            "REVERSED",
        }
        for p in dataset[3]
    )


def test_merchant_registry_count():
    registry = generate_merchant_registry(GenerationContext())

    assert len(registry) == 100


def test_merchant_category_count():
    registry = generate_merchant_registry(GenerationContext())

    assert len(set(registry.values())) == 10


def test_merchant_registry_reproducibility():
    assert generate_merchant_registry(
        GenerationContext()
    ) == generate_merchant_registry(GenerationContext())


def test_valid_merchant_references(dataset):
    registry = generate_merchant_registry(GenerationContext())

    assert all(p.merchant_id in registry for p in dataset[3])


def test_consistent_merchant_categories(dataset):
    registry = generate_merchant_registry(GenerationContext())

    assert all(registry[p.merchant_id] == p.merchant_category for p in dataset[3])


def test_category_amount_limits(dataset):
    context = GenerationContext()

    categories = context.config["card_payment_generation"]["merchant_categories"]

    assert all(
        p.amount_pence <= categories[p.merchant_category]["maximum_pence"]
        for p in dataset[3]
    )


def test_event_time_order(dataset):
    timestamps = [p.payment_timestamp for p in dataset[3]]

    assert timestamps == sorted(timestamps)


def test_ingestion_after_payment(dataset):
    assert all(p.ingestion_timestamp >= p.payment_timestamp for p in dataset[3])


def test_ingestion_delay_boundaries(dataset):
    assert all(
        timedelta(seconds=1)
        <= p.ingestion_timestamp - p.payment_timestamp
        <= timedelta(seconds=30)
        for p in dataset[3]
    )


def test_payment_time_boundaries(dataset):
    context = GenerationContext()

    assert all(
        context.history_start <= p.payment_timestamp <= context.reference_timestamp
        for p in dataset[3]
    )


def test_ingestion_before_reference(dataset):
    context = GenerationContext()

    assert all(p.ingestion_timestamp <= context.reference_timestamp for p in dataset[3])


def test_payment_after_account_opening(dataset):
    index = {a.account_id: a for a in dataset[2]}

    assert all(p.payment_timestamp >= index[p.account_id].opened_at for p in dataset[3])


def test_restricted_accounts_declined(dataset):
    index = {a.account_id: a for a in dataset[2]}

    restricted = [p for p in dataset[3] if index[p.account_id].status != "ACTIVE"]

    assert restricted

    assert all(p.payment_status == "DECLINED" for p in restricted)


def test_payment_business_rules(dataset):
    assert all(not validate_card_payment(p) for p in dataset[3])


def test_payment_dataset_integrity(dataset):

    names = (
        "branches",
        "customers",
        "accounts",
        "card_payments",
    )

    records = {
        name: [record.model_dump(mode="json") for record in values]
        for name, values in zip(names, dataset, strict=True)
    }

    report = validate_integrity(records)

    assert report["status"] == "PASS"
    assert report["total_issues"] == 0
    assert report["total_records"] == 8020


def test_reproducible_payments(dataset):
    accounts = dataset[2]

    first = generate_card_payments(
        GenerationContext(),
        accounts,
        count=100,
    )

    second = generate_card_payments(
        GenerationContext(),
        accounts,
        count=100,
    )

    assert first == second


def test_custom_payment_count(dataset):
    payments = generate_card_payments(
        GenerationContext(),
        dataset[2],
        count=10,
    )

    assert len(payments) == 10


@pytest.mark.parametrize("count", [0, -1, True])
def test_invalid_payment_count(dataset, count):
    with pytest.raises(ValueError):
        generate_card_payments(
            GenerationContext(),
            dataset[2],
            count=count,
        )


def test_missing_accounts():
    with pytest.raises(ValueError):
        generate_card_payments(
            GenerationContext(),
            [],
        )


def test_duplicate_accounts(dataset):
    accounts = dataset[2]

    with pytest.raises(ValueError):
        generate_card_payments(
            GenerationContext(),
            accounts + [accounts[0]],
        )


def test_invalid_merchant_count():
    context = GenerationContext()

    settings = context.config["card_payment_generation"]

    settings["merchant_count"] = 1

    with pytest.raises(ValueError):
        validate_payment_settings(settings)


def test_invalid_merchant_probabilities():
    context = GenerationContext()

    settings = context.config["card_payment_generation"]

    settings["merchant_categories"]["GROCERIES"]["probability"] = 0.99

    with pytest.raises(ValueError):
        validate_payment_settings(settings)


def test_invalid_payment_delay():
    context = GenerationContext()

    settings = context.config["card_payment_generation"]

    settings["ingestion_delay"]["maximum_seconds"] = -1

    with pytest.raises(ValueError):
        validate_payment_settings(settings)


def test_approved_payments_exist(dataset):
    assert any(p.payment_status == "APPROVED" for p in dataset[3])


def test_declined_payments_exist(dataset):
    assert any(p.payment_status == "DECLINED" for p in dataset[3])


def test_payments_do_not_modify_accounts(dataset):
    accounts = dataset[2]

    before = [a.model_dump() for a in accounts]

    generate_card_payments(
        GenerationContext(),
        accounts,
        count=100,
    )

    assert before == [a.model_dump() for a in accounts]
