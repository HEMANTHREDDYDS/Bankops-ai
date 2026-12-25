"""Tests for synthetic transaction generation."""

from datetime import timedelta

import pytest

from data_generator.context import GenerationContext
from data_generator.generators.accounts import generate_accounts
from data_generator.generators.branches import generate_branches
from data_generator.generators.customers import generate_customers
from data_generator.generators.transactions import (
    generate_transactions,
    select_direction,
    validate_transaction_settings,
)
from data_generator.quality.transaction_balances import (
    reconcile_transaction_balances,
)
from models.banking import Transaction
from validation.business_rules import validate_transaction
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

    transactions = generate_transactions(
        context,
        accounts,
    )

    return branches, customers, accounts, transactions


def test_transaction_count(dataset):
    assert len(dataset[3]) == 10000


def test_transaction_model_types(dataset):
    assert all(isinstance(t, Transaction) for t in dataset[3])


def test_unique_transaction_ids(dataset):
    transactions = dataset[3]

    assert len({t.transaction_id for t in transactions}) == len(transactions)


def test_transaction_identifier(dataset):
    assert dataset[3][0].transaction_id == "TXN00000001"


def test_valid_account_references(dataset):
    account_ids = {a.account_id for a in dataset[2]}

    assert all(t.account_id in account_ids for t in dataset[3])


def test_positive_integer_amounts(dataset):
    assert all(type(t.amount_pence) is int and t.amount_pence > 0 for t in dataset[3])


def test_transaction_currency(dataset):
    assert all(t.currency == "GBP" for t in dataset[3])


def test_valid_transaction_types(dataset):
    assert all(
        t.transaction_type
        in {
            "DEPOSIT",
            "WITHDRAWAL",
            "TRANSFER",
            "PAYMENT",
            "REFUND",
        }
        for t in dataset[3]
    )


def test_valid_transaction_status(dataset):
    assert all(t.status in {"SUCCESS", "FAILED", "PENDING"} for t in dataset[3])


def test_valid_transaction_channels(dataset):
    assert all(
        t.channel in {"MOBILE", "WEB", "ATM", "BRANCH", "API"} for t in dataset[3]
    )


def test_credit_directions(dataset):
    assert all(
        t.direction == "CREDIT"
        for t in dataset[3]
        if t.transaction_type in {"DEPOSIT", "REFUND"}
    )


def test_debit_directions(dataset):
    assert all(
        t.direction == "DEBIT"
        for t in dataset[3]
        if t.transaction_type in {"WITHDRAWAL", "PAYMENT"}
    )


def test_event_time_order(dataset):
    timestamps = [t.transaction_timestamp for t in dataset[3]]

    assert timestamps == sorted(timestamps)


def test_ingestion_after_event(dataset):
    assert all(t.ingestion_timestamp >= t.transaction_timestamp for t in dataset[3])


def test_ingestion_delay_boundaries(dataset):
    assert all(
        timedelta(seconds=1)
        <= t.ingestion_timestamp - t.transaction_timestamp
        <= timedelta(seconds=120)
        for t in dataset[3]
    )


def test_event_time_boundaries(dataset):
    context = GenerationContext()

    assert all(
        context.history_start <= t.transaction_timestamp <= context.reference_timestamp
        for t in dataset[3]
    )


def test_ingestion_before_reference(dataset):
    context = GenerationContext()

    assert all(t.ingestion_timestamp <= context.reference_timestamp for t in dataset[3])


def test_transaction_after_account_opening(dataset):
    index = {a.account_id: a for a in dataset[2]}

    assert all(
        t.transaction_timestamp >= index[t.account_id].opened_at for t in dataset[3]
    )


def test_restricted_account_transactions(dataset):
    index = {a.account_id: a for a in dataset[2]}

    restricted = [t for t in dataset[3] if index[t.account_id].status != "ACTIVE"]

    assert restricted
    assert all(t.status == "FAILED" for t in restricted)


def test_transaction_business_rules(dataset):
    assert all(not validate_transaction(t) for t in dataset[3])


def test_full_dataset_integrity(dataset):

    names = (
        "branches",
        "customers",
        "accounts",
        "transactions",
    )

    records = {
        name: [record.model_dump(mode="json") for record in values]
        for name, values in zip(names, dataset, strict=True)
    }

    report = validate_integrity(records)

    assert report["status"] == "PASS"
    assert report["total_records"] == 13020
    assert report["total_issues"] == 0


def test_reproducible_transactions(dataset):
    accounts = dataset[2]

    first = generate_transactions(
        GenerationContext(),
        accounts,
        count=100,
    )

    second = generate_transactions(
        GenerationContext(),
        accounts,
        count=100,
    )

    assert first == second


def test_custom_transaction_count(dataset):
    transactions = generate_transactions(
        GenerationContext(),
        dataset[2],
        count=10,
    )

    assert len(transactions) == 10


@pytest.mark.parametrize("count", [0, -1, True])
def test_invalid_transaction_count(dataset, count):
    with pytest.raises(ValueError):
        generate_transactions(
            GenerationContext(),
            dataset[2],
            count=count,
        )


def test_missing_accounts():
    with pytest.raises(ValueError):
        generate_transactions(
            GenerationContext(),
            [],
        )


def test_duplicate_accounts(dataset):
    accounts = dataset[2]

    with pytest.raises(ValueError):
        generate_transactions(
            GenerationContext(),
            accounts + [accounts[0]],
        )


def test_invalid_transaction_type():
    with pytest.raises(ValueError):
        select_direction(
            GenerationContext(),
            "UNKNOWN",
        )


def test_invalid_transaction_settings():
    context = GenerationContext()

    settings = context.config["transaction_generation"]

    settings["transfer_credit_probability"] = 1.5

    with pytest.raises(ValueError):
        validate_transaction_settings(settings)


def test_financial_reconciliation(dataset):
    report = reconcile_transaction_balances(
        dataset[2],
        dataset[3],
    )

    assert report["status"] == "PASS"
    assert report["difference_pence"] == 0
    assert report["total_issues"] == 0


def test_no_negative_balances(dataset):
    report = reconcile_transaction_balances(
        dataset[2],
        dataset[3],
    )

    assert report["negative_balance_accounts"] == 0


def test_failed_transactions_do_not_change_balance(dataset):

    account = dataset[2][0]

    transaction = dataset[3][0].model_copy(
        update={
            "account_id": account.account_id,
            "status": "FAILED",
        }
    )

    report = reconcile_transaction_balances(
        [account],
        [transaction],
    )

    assert report["closing_balance_pence"] == account.opening_balance_pence


def test_pending_transactions_do_not_change_balance(dataset):

    account = dataset[2][0]

    transaction = dataset[3][0].model_copy(
        update={
            "account_id": account.account_id,
            "status": "PENDING",
        }
    )

    report = reconcile_transaction_balances(
        [account],
        [transaction],
    )

    assert report["closing_balance_pence"] == account.opening_balance_pence


def test_insufficient_funds_detected(dataset):

    account = next(a for a in dataset[2] if a.status == "ACTIVE")

    transaction = dataset[3][0].model_copy(
        update={
            "account_id": account.account_id,
            "transaction_type": "PAYMENT",
            "direction": "DEBIT",
            "status": "SUCCESS",
            "amount_pence": (account.opening_balance_pence + 1),
        }
    )

    report = reconcile_transaction_balances(
        [account],
        [transaction],
    )

    assert report["status"] == "FAIL"

    assert any(
        issue["code"] == "NEGATIVE_ACCOUNT_BALANCE" for issue in report["issues"]
    )


def test_orphan_transaction_detected(dataset):

    transaction = dataset[3][0].model_copy(update={"account_id": "ACC_UNKNOWN"})

    report = reconcile_transaction_balances(
        dataset[2],
        [transaction],
    )

    assert report["status"] == "FAIL"

    assert any(issue["code"] == "ACCOUNT_NOT_FOUND" for issue in report["issues"])
