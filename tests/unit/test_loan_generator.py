"""Tests for synthetic banking loan generation."""

from datetime import UTC, datetime

import pytest

from data_generator.context import GenerationContext
from data_generator.generators.customers import generate_customers
from data_generator.generators.loans import (
    completed_months,
    generate_loans,
    validate_loan_settings,
)
from models.banking import Loan
from validation.business_rules import validate_loan
from validation.referential_integrity import validate_integrity


@pytest.fixture(scope="module")
def dataset():

    context = GenerationContext()

    customers = generate_customers(context)

    loans = generate_loans(
        context,
        customers,
    )

    return customers, loans


def test_loan_count(dataset):
    assert len(dataset[1]) == 500


def test_loan_model_types(dataset):
    assert all(isinstance(loan, Loan) for loan in dataset[1])


def test_unique_loan_ids(dataset):
    loans = dataset[1]

    assert len({loan.loan_id for loan in loans}) == len(loans)


def test_loan_identifier(dataset):
    assert dataset[1][0].loan_id == "LON00000001"


def test_valid_customer_references(dataset):
    customers, loans = dataset

    customer_ids = {customer.customer_id for customer in customers}

    assert all(loan.customer_id in customer_ids for loan in loans)


def test_eligible_customers(dataset):
    customers, loans = dataset

    index = {customer.customer_id: customer for customer in customers}

    assert all(
        index[loan.customer_id].status == "ACTIVE"
        and index[loan.customer_id].kyc_status == "VERIFIED"
        for loan in loans
    )


def test_business_loan_eligibility(dataset):
    customers, loans = dataset

    index = {customer.customer_id: customer for customer in customers}

    assert all(
        index[loan.customer_id].customer_segment == "BUSINESS"
        for loan in loans
        if loan.loan_type == "BUSINESS"
    )


def test_valid_loan_types(dataset):
    assert all(
        loan.loan_type
        in {
            "PERSONAL",
            "MORTGAGE",
            "BUSINESS",
            "AUTO",
        }
        for loan in dataset[1]
    )


def test_positive_integer_principal(dataset):
    assert all(
        type(loan.principal_pence) is int and loan.principal_pence > 0
        for loan in dataset[1]
    )


def test_outstanding_balance_boundaries(dataset):
    assert all(
        0 <= loan.outstanding_balance_pence <= loan.principal_pence
        for loan in dataset[1]
    )


def test_closed_loan_balances(dataset):
    assert all(
        loan.outstanding_balance_pence == 0
        for loan in dataset[1]
        if loan.status == "CLOSED"
    )


def test_active_loan_balances(dataset):
    assert all(
        loan.outstanding_balance_pence > 0
        for loan in dataset[1]
        if loan.status == "ACTIVE"
    )


def test_defaulted_loan_balances(dataset):
    assert all(
        loan.outstanding_balance_pence > 0
        for loan in dataset[1]
        if loan.status == "DEFAULTED"
    )


def test_product_principal_limits(dataset):
    products = GenerationContext().config["loan_generation"]["products"]

    assert all(
        products[loan.loan_type]["minimum_pence"]
        <= loan.principal_pence
        <= products[loan.loan_type]["maximum_pence"]
        for loan in dataset[1]
    )


def test_product_interest_rates(dataset):
    products = GenerationContext().config["loan_generation"]["products"]

    assert all(
        products[loan.loan_type]["minimum_rate_bps"]
        <= loan.interest_rate_bps
        <= products[loan.loan_type]["maximum_rate_bps"]
        for loan in dataset[1]
    )


def test_product_loan_terms(dataset):
    products = GenerationContext().config["loan_generation"]["products"]

    assert all(
        loan.term_months in products[loan.loan_type]["terms_months"]
        for loan in dataset[1]
    )


def test_loan_after_customer_registration(dataset):
    customers, loans = dataset

    index = {customer.customer_id: customer for customer in customers}

    assert all(loan.issued_at >= index[loan.customer_id].created_at for loan in loans)


def test_loan_timestamp_order(dataset):
    assert all(loan.updated_at >= loan.issued_at for loan in dataset[1])


def test_loan_reference_timestamp(dataset):
    context = GenerationContext()

    assert all(loan.updated_at == context.reference_timestamp for loan in dataset[1])


def test_loan_business_rules(dataset):
    assert all(not validate_loan(loan) for loan in dataset[1])


def test_loan_integrity(dataset):
    customers, loans = dataset

    report = validate_integrity(
        {
            "customers": [customer.model_dump(mode="json") for customer in customers],
            "loans": [loan.model_dump(mode="json") for loan in loans],
        }
    )

    assert report["status"] == "PASS"
    assert report["total_issues"] == 0
    assert report["total_records"] == 1500


def test_reproducible_loans(dataset):
    customers = dataset[0]

    first = generate_loans(
        GenerationContext(),
        customers,
        count=100,
    )

    second = generate_loans(
        GenerationContext(),
        customers,
        count=100,
    )

    assert first == second


def test_custom_loan_count(dataset):
    loans = generate_loans(
        GenerationContext(),
        dataset[0],
        count=10,
    )

    assert len(loans) == 10


@pytest.mark.parametrize("count", [0, -1, True])
def test_invalid_loan_count(dataset, count):
    with pytest.raises(ValueError):
        generate_loans(
            GenerationContext(),
            dataset[0],
            count=count,
        )


def test_missing_customers():
    with pytest.raises(ValueError):
        generate_loans(
            GenerationContext(),
            [],
        )


def test_duplicate_customers(dataset):
    customers = dataset[0]

    with pytest.raises(ValueError):
        generate_loans(
            GenerationContext(),
            customers + [customers[0]],
        )


def test_no_eligible_customers(dataset):
    customers = [
        customer.model_copy(update={"status": "INACTIVE"})
        for customer in dataset[0][:5]
    ]

    with pytest.raises(ValueError):
        generate_loans(
            GenerationContext(),
            customers,
        )


def test_invalid_default_probability():
    settings = GenerationContext().config["loan_generation"]

    settings["default_probability"]["HIGH"] = 1.5

    with pytest.raises(ValueError):
        validate_loan_settings(settings)


def test_invalid_product_term():
    settings = GenerationContext().config["loan_generation"]

    settings["products"]["PERSONAL"]["terms_months"] = [0]

    with pytest.raises(ValueError):
        validate_loan_settings(settings)


def test_completed_calendar_months():
    start = datetime(2025, 1, 15, tzinfo=UTC)

    end = datetime(2025, 7, 15, tzinfo=UTC)

    assert completed_months(start, end) == 6


def test_incomplete_calendar_month():
    start = datetime(2025, 1, 15, tzinfo=UTC)

    end = datetime(2025, 7, 14, tzinfo=UTC)

    assert completed_months(start, end) == 5


def test_invalid_loan_date_range():
    start = datetime(2026, 1, 1, tzinfo=UTC)

    end = datetime(2025, 1, 1, tzinfo=UTC)

    with pytest.raises(ValueError):
        completed_months(start, end)
