"""Tests for synthetic banking customer generation."""

from datetime import date

import pytest

from data_generator.config import load_generator_config
from data_generator.context import GenerationContext
from data_generator.generators.customers import (
    calculate_age,
    generate_customers,
)
from models.banking import Customer
from validation.business_rules import validate_customer
from validation.referential_integrity import validate_integrity


@pytest.fixture(scope="module")
def customers():
    return generate_customers(GenerationContext())


def test_default_customer_count(customers):
    assert len(customers) == 1000


def test_customer_model_types(customers):
    assert all(isinstance(customer, Customer) for customer in customers)


def test_unique_customer_ids(customers):
    assert len({customer.customer_id for customer in customers}) == len(customers)


def test_customer_id_format(customers):
    assert customers[0].customer_id == "CUS00000001"


def test_unique_email_addresses(customers):
    assert len({customer.email for customer in customers}) == len(customers)


def test_synthetic_email_domain(customers):
    assert all(customer.email.endswith("@example.com") for customer in customers)


def test_nonempty_names(customers):
    assert all(customer.first_name and customer.last_name for customer in customers)


def test_valid_customer_segments(customers):
    assert all(
        customer.customer_segment in {"RETAIL", "PREMIUM", "BUSINESS"}
        for customer in customers
    )


def test_valid_risk_ratings(customers):
    assert all(
        customer.risk_rating in {"LOW", "MEDIUM", "HIGH"} for customer in customers
    )


def test_valid_customer_status(customers):
    assert all(
        customer.status in {"ACTIVE", "INACTIVE", "SUSPENDED"} for customer in customers
    )


def test_valid_kyc_status(customers):
    assert all(
        customer.kyc_status in {"VERIFIED", "PENDING", "REJECTED"}
        for customer in customers
    )


def test_active_customer_kyc(customers):
    assert all(
        customer.kyc_status == "VERIFIED"
        for customer in customers
        if customer.status == "ACTIVE"
    )


def test_adult_customers_at_registration(customers):
    assert all(
        calculate_age(
            customer.date_of_birth,
            customer.created_at.date(),
        )
        >= 18
        for customer in customers
    )


def test_customer_age_upper_bound(customers):
    context = GenerationContext()

    assert all(
        calculate_age(
            customer.date_of_birth,
            context.reference_timestamp.date(),
        )
        <= 120
        for customer in customers
    )


def test_customer_timestamp_order(customers):
    assert all(customer.created_at <= customer.updated_at for customer in customers)


def test_customer_creation_before_history(customers):
    context = GenerationContext()

    assert all(customer.created_at <= context.history_start for customer in customers)


def test_customer_updates_before_reference(customers):
    context = GenerationContext()

    assert all(
        customer.updated_at <= context.reference_timestamp for customer in customers
    )


def test_customer_business_rules(customers):
    assert all(not validate_customer(customer) for customer in customers)


def test_customer_integrity(customers):
    records = [customer.model_dump(mode="json") for customer in customers]

    report = validate_integrity({"customers": records})

    assert report["status"] == "PASS"
    assert report["total_issues"] == 0


def test_reproducible_customers():
    first = generate_customers(
        GenerationContext(),
        count=100,
    )

    second = generate_customers(
        GenerationContext(),
        count=100,
    )

    assert first == second


def test_custom_customer_count():
    customers = generate_customers(
        GenerationContext(),
        count=10,
    )

    assert len(customers) == 10


@pytest.mark.parametrize("count", [0, -1, True])
def test_invalid_customer_count(count):
    with pytest.raises(ValueError):
        generate_customers(
            GenerationContext(),
            count=count,
        )


def test_integration_profile():
    config = load_generator_config("integration")

    customers = generate_customers(GenerationContext(config))

    assert len(customers) == 10000


def test_age_before_birthday():
    assert (
        calculate_age(
            date(2000, 12, 25),
            date(2026, 12, 24),
        )
        == 25
    )


def test_age_on_birthday():
    assert (
        calculate_age(
            date(2000, 12, 25),
            date(2026, 12, 25),
        )
        == 26
    )
