"""Tests for merchant settlement generation."""

from datetime import timedelta

import pytest

from data_generator.context import GenerationContext
from data_generator.generators.accounts import generate_accounts
from data_generator.generators.branches import generate_branches
from data_generator.generators.card_payments import (
    generate_card_payments,
)
from data_generator.generators.customers import generate_customers
from data_generator.generators.settlements import (
    generate_settlements,
    validate_settlement_settings,
)
from models.banking import Settlement
from validation.reconciliation import reconcile_settlements


@pytest.fixture(scope="module")
def dataset():

    context = GenerationContext()

    branches = generate_branches(context)
    customers = generate_customers(context)

    accounts = generate_accounts(context, customers, branches)

    payments = generate_card_payments(context, accounts)
    settlements = generate_settlements(context, payments)

    return payments, settlements


def test_settlements_exist(dataset):
    assert dataset[1]


def test_model_types(dataset):
    assert all(isinstance(s, Settlement) for s in dataset[1])


def test_unique_settlement_ids(dataset):
    settlements = dataset[1]

    assert len({s.settlement_id for s in settlements}) == len(settlements)


def test_unique_payment_references(dataset):
    settlements = dataset[1]

    assert len({s.payment_id for s in settlements}) == len(settlements)


def test_approved_payment_references(dataset):
    payments, settlements = dataset

    approved = {p.payment_id for p in payments if p.payment_status == "APPROVED"}

    assert all(s.payment_id in approved for s in settlements)


def test_gross_amount_consistency(dataset):
    payments, settlements = dataset

    index = {p.payment_id: p for p in payments}

    assert all(
        s.gross_amount_pence == index[s.payment_id].amount_pence for s in settlements
    )


def test_exact_financial_equation(dataset):
    assert all(
        s.gross_amount_pence == s.fee_pence + s.net_amount_pence for s in dataset[1]
    )


def test_nonnegative_fees(dataset):
    assert all(s.fee_pence >= 0 for s in dataset[1])


def test_nonnegative_net_amounts(dataset):
    assert all(s.net_amount_pence >= 0 for s in dataset[1])


def test_currency_consistency(dataset):
    assert all(s.currency == "GBP" for s in dataset[1])


def test_valid_statuses(dataset):
    assert all(
        s.settlement_status in {"SETTLED", "PENDING", "FAILED"} for s in dataset[1]
    )


def test_settlement_delay(dataset):
    payments, settlements = dataset

    index = {p.payment_id: p for p in payments}

    assert all(
        timedelta(hours=1)
        <= s.settlement_timestamp - index[s.payment_id].payment_timestamp
        <= timedelta(hours=72)
        for s in settlements
    )


def test_no_future_settlements(dataset):
    context = GenerationContext()

    assert all(
        s.settlement_timestamp <= context.reference_timestamp for s in dataset[1]
    )


def test_reproducibility(dataset):
    payments = dataset[0]

    assert generate_settlements(GenerationContext(), payments) == generate_settlements(
        GenerationContext(), payments
    )


def test_empty_payments():
    assert generate_settlements(GenerationContext(), []) == []


def test_duplicate_payment_ids(dataset):
    payments = dataset[0]

    with pytest.raises(ValueError):
        generate_settlements(
            GenerationContext(),
            payments + [payments[0]],
        )


def test_zero_selection_probability(dataset):
    context = GenerationContext()

    context.config["settlements"]["settlement_probability"] = 0

    assert generate_settlements(context, dataset[0]) == []


def test_invalid_selection_probability():
    settings = GenerationContext().config["settlements"]

    settings["settlement_probability"] = 1.5

    with pytest.raises(ValueError):
        validate_settlement_settings(settings)


def test_invalid_fee_configuration():
    settings = GenerationContext().config["settlements"]

    settings["fee_basis_points"] = -1

    with pytest.raises(ValueError):
        validate_settlement_settings(settings)


def test_invalid_delay_configuration():
    settings = GenerationContext().config["settlements"]

    settings["maximum_delay_hours"] = -1

    with pytest.raises(ValueError):
        validate_settlement_settings(settings)


def test_invalid_status_distribution():
    settings = GenerationContext().config["settlements"]

    settings["status_distribution"]["SETTLED"] = 0.5

    with pytest.raises(ValueError):
        validate_settlement_settings(settings)


def test_reconciliation(dataset):
    payments, settlements = dataset

    report = reconcile_settlements(
        [p.model_dump(mode="json") for p in payments],
        [s.model_dump(mode="json") for s in settlements],
    )

    assert report["status"] == "PASS"
    assert not report["issues"]
