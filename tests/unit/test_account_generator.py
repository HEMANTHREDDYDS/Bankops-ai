"""Tests for relational synthetic account generation."""

import pytest

from data_generator.context import GenerationContext
from data_generator.generators.accounts import (
    generate_accounts,
)
from data_generator.generators.branches import (
    generate_branches,
)
from data_generator.generators.customers import (
    generate_customers,
)
from models.banking import Account
from validation.business_rules import validate_account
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

    return branches, customers, accounts


def test_account_count(dataset):
    assert len(dataset[2]) == 2000


def test_account_model_types(dataset):
    assert all(isinstance(a, Account) for a in dataset[2])


def test_unique_account_ids(dataset):
    accounts = dataset[2]

    assert len({a.account_id for a in accounts}) == len(accounts)


def test_account_id_format(dataset):
    assert dataset[2][0].account_id == "ACC00000001"


def test_valid_customer_references(dataset):
    _, customers, accounts = dataset

    customer_ids = {c.customer_id for c in customers}

    assert all(a.customer_id in customer_ids for a in accounts)


def test_valid_branch_references(dataset):
    branches, _, accounts = dataset

    branch_ids = {b.branch_id for b in branches}

    assert all(a.branch_id in branch_ids for a in accounts)


def test_customer_account_coverage(dataset):
    _, customers, accounts = dataset

    assert {a.customer_id for a in accounts} == {c.customer_id for c in customers}


def test_account_currency(dataset):
    assert all(a.currency == "GBP" for a in dataset[2])


def test_integer_opening_balances(dataset):
    assert all(type(a.opening_balance_pence) is int for a in dataset[2])


def test_nonnegative_opening_balances(dataset):
    assert all(a.opening_balance_pence >= 0 for a in dataset[2])


def test_valid_account_types(dataset):
    assert all(a.account_type in {"CURRENT", "SAVINGS", "BUSINESS"} for a in dataset[2])


def test_valid_account_statuses(dataset):
    assert all(a.status in {"ACTIVE", "FROZEN", "CLOSED"} for a in dataset[2])


def test_business_account_eligibility(dataset):
    _, customers, accounts = dataset

    index = {c.customer_id: c for c in customers}

    assert all(
        index[a.customer_id].customer_segment == "BUSINESS"
        for a in accounts
        if a.account_type == "BUSINESS"
    )


def test_inactive_customer_accounts(dataset):
    _, customers, accounts = dataset

    index = {c.customer_id: c for c in customers}

    assert all(
        a.status == "CLOSED"
        for a in accounts
        if index[a.customer_id].status == "INACTIVE"
    )


def test_suspended_customer_accounts(dataset):
    _, customers, accounts = dataset

    index = {c.customer_id: c for c in customers}

    assert all(
        a.status in {"FROZEN", "CLOSED"}
        for a in accounts
        if index[a.customer_id].status == "SUSPENDED"
    )


def test_account_after_customer_creation(dataset):
    _, customers, accounts = dataset

    index = {c.customer_id: c for c in customers}

    assert all(a.opened_at >= index[a.customer_id].created_at for a in accounts)


def test_account_after_branch_creation(dataset):
    branches, _, accounts = dataset

    index = {b.branch_id: b for b in branches}

    assert all(a.opened_at >= index[a.branch_id].created_at for a in accounts)


def test_account_timestamp_order(dataset):
    assert all(a.updated_at >= a.opened_at for a in dataset[2])


def test_account_opening_before_history(dataset):
    context = GenerationContext()

    assert all(a.opened_at <= context.history_start for a in dataset[2])


def test_account_business_rules(dataset):
    assert all(not validate_account(a) for a in dataset[2])


def test_dataset_integrity(dataset):
    branches, customers, accounts = dataset

    report = validate_integrity(
        {
            "branches": [b.model_dump(mode="json") for b in branches],
            "customers": [c.model_dump(mode="json") for c in customers],
            "accounts": [a.model_dump(mode="json") for a in accounts],
        }
    )

    assert report["status"] == "PASS"
    assert report["total_issues"] == 0
    assert report["total_records"] == 3020


def test_reproducible_accounts(dataset):
    branches, customers, _ = dataset

    first = generate_accounts(
        GenerationContext(),
        customers,
        branches,
        count=100,
    )

    second = generate_accounts(
        GenerationContext(),
        customers,
        branches,
        count=100,
    )

    assert first == second


def test_custom_account_count(dataset):
    branches, customers, _ = dataset

    accounts = generate_accounts(
        GenerationContext(),
        customers,
        branches,
        count=10,
    )

    assert len(accounts) == 10


def test_missing_customers(dataset):
    branches, _, _ = dataset

    with pytest.raises(ValueError):
        generate_accounts(
            GenerationContext(),
            [],
            branches,
        )


def test_missing_branches(dataset):
    _, customers, _ = dataset

    with pytest.raises(ValueError):
        generate_accounts(
            GenerationContext(),
            customers,
            [],
        )


@pytest.mark.parametrize("count", [0, -1, True])
def test_invalid_account_count(dataset, count):
    branches, customers, _ = dataset

    with pytest.raises(ValueError):
        generate_accounts(
            GenerationContext(),
            customers,
            branches,
            count=count,
        )


def test_duplicate_customer_references(dataset):
    branches, customers, _ = dataset

    with pytest.raises(ValueError):
        generate_accounts(
            GenerationContext(),
            customers + [customers[0]],
            branches,
        )


def test_duplicate_branch_references(dataset):
    branches, customers, _ = dataset

    with pytest.raises(ValueError):
        generate_accounts(
            GenerationContext(),
            customers,
            branches + [branches[0]],
        )
