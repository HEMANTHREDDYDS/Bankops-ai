"""Generate synthetic NovaBank customer master data."""

from datetime import date, timedelta

from data_generator.config import get_record_counts
from data_generator.context import GenerationContext
from models.banking import Customer
from validation.business_rules import validate_customer


def calculate_age(
    birth_date: date,
    reference_date: date,
) -> int:
    """Calculate completed years of age."""

    return (
        reference_date.year
        - birth_date.year
        - (
            (reference_date.month, reference_date.day)
            < (birth_date.month, birth_date.day)
        )
    )


def generate_birth_date(
    context: GenerationContext,
    reference_date: date,
) -> date:
    """Generate a deterministic adult birth date."""

    minimum_days = 19 * 366
    maximum_days = 80 * 365

    age_days = context.random.randint(
        minimum_days,
        maximum_days,
    )

    return reference_date - timedelta(days=age_days)


def generate_customers(
    context: GenerationContext,
    count: int | None = None,
) -> list[Customer]:
    """Generate schema-valid synthetic banking customers."""

    if count is None:
        count = get_record_counts(context.config)["customers"]

    if type(count) is not int or count <= 0:
        raise ValueError("Customer count must be a positive integer")

    customers = []

    earliest_creation = context.history_start - timedelta(days=365 * 8)

    for index in range(1, count + 1):
        customer_id = context.make_id("CUS", index)

        created_at = context.random_timestamp(
            start=earliest_creation,
            end=context.history_start,
        )

        updated_at = context.random_timestamp(
            start=created_at,
            end=context.reference_timestamp,
        )

        birth_date = generate_birth_date(
            context,
            created_at.date(),
        )

        status = context.weighted_choice("customer_status")

        kyc_status = (
            "VERIFIED"
            if status == "ACTIVE"
            else context.weighted_choice("inactive_customer_kyc")
        )

        customer = Customer(
            customer_id=customer_id,
            first_name=context.faker.first_name(),
            last_name=context.faker.last_name(),
            email=f"customer{index:08d}@example.com",
            date_of_birth=birth_date,
            customer_segment=context.weighted_choice("customer_segment"),
            risk_rating=context.weighted_choice("customer_risk"),
            kyc_status=kyc_status,
            status=status,
            created_at=created_at,
            updated_at=updated_at,
        )

        issues = validate_customer(customer)

        if issues:
            raise ValueError(f"Invalid generated customer {customer_id}: {issues}")

        customers.append(customer)

    return customers
