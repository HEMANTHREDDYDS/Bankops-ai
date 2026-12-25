"""Generate synthetic banking loan portfolios."""

from datetime import datetime
from math import isfinite

from data_generator.config import get_record_counts
from data_generator.context import GenerationContext
from data_generator.finance.amortisation import (
    outstanding_balance_pence,
)
from models.banking import Customer, Loan
from validation.business_rules import validate_loan


def validate_loan_settings(settings: dict) -> None:
    """Validate loan-specific generation settings."""

    probabilities = settings["default_probability"]

    if set(probabilities) != {"LOW", "MEDIUM", "HIGH"}:
        raise ValueError("Invalid loan risk categories")

    for probability in [
        *probabilities.values(),
        settings["early_repayment_probability"],
    ]:
        if (
            type(probability) not in (int, float)
            or not isfinite(probability)
            or not 0 <= probability <= 1
        ):
            raise ValueError("Invalid loan probability")

    products = settings["products"]

    if set(products) != {"PERSONAL", "MORTGAGE", "BUSINESS", "AUTO"}:
        raise ValueError("Invalid loan products")

    for product in products.values():
        minimum = product["minimum_pence"]
        median = product["median_pence"]
        maximum = product["maximum_pence"]
        sigma = product["sigma"]

        if (
            any(type(value) is not int for value in (minimum, median, maximum))
            or not 1 <= minimum <= median <= maximum <= 2**63 - 1
            or type(sigma) not in (int, float)
            or not isfinite(sigma)
            or sigma < 0
        ):
            raise ValueError("Invalid loan amount settings")

        minimum_rate = product["minimum_rate_bps"]
        maximum_rate = product["maximum_rate_bps"]

        if (
            type(minimum_rate) is not int
            or type(maximum_rate) is not int
            or not 0 <= minimum_rate <= maximum_rate <= 10000
        ):
            raise ValueError("Invalid loan rate settings")

        terms = product["terms_months"]

        if not terms or any(
            type(term) is not int or not 1 <= term <= 480 for term in terms
        ):
            raise ValueError("Invalid loan terms")


def completed_months(
    start: datetime,
    end: datetime,
) -> int:
    """Calculate elapsed whole calendar months."""

    if end < start:
        raise ValueError("Invalid loan date range")

    months = (end.year - start.year) * 12 + end.month - start.month

    if (end.day, end.time()) < (start.day, start.time()):
        months -= 1

    return max(0, months)


def select_loan_type(
    context: GenerationContext,
    customer: Customer,
) -> str:
    """Select a product permitted for the customer."""

    distribution = context.config["distributions"]["loan_type"]

    eligible = {
        name: weight
        for name, weight in distribution.items()
        if name != "BUSINESS" or customer.customer_segment == "BUSINESS"
    }

    return context.random.choices(
        list(eligible),
        weights=list(eligible.values()),
        k=1,
    )[0]


def generate_loans(
    context: GenerationContext,
    customers: list[Customer],
    count: int | None = None,
) -> list[Loan]:
    """Generate validated synthetic loans."""

    if count is None:
        count = get_record_counts(context.config)["loans"]

    if type(count) is not int or count <= 0:
        raise ValueError("Loan count must be positive")

    if not customers:
        raise ValueError("Customers are required")

    if len({customer.customer_id for customer in customers}) != len(customers):
        raise ValueError("Duplicate customer identifiers")

    eligible_customers = [
        customer
        for customer in customers
        if customer.status == "ACTIVE"
        and customer.kyc_status == "VERIFIED"
        and customer.created_at <= context.reference_timestamp
    ]

    if not eligible_customers:
        raise ValueError("Eligible customers are required")

    settings = context.config["loan_generation"]

    validate_loan_settings(settings)

    loans = []

    for index in range(1, count + 1):
        customer = context.random.choice(eligible_customers)

        loan_type = select_loan_type(
            context,
            customer,
        )

        product = settings["products"][loan_type]

        principal = context.random_money(
            median_pence=product["median_pence"],
            sigma=product["sigma"],
            minimum=product["minimum_pence"],
            maximum=product["maximum_pence"],
        )

        rate = context.random.randint(
            product["minimum_rate_bps"],
            product["maximum_rate_bps"],
        )

        term = context.random.choice(product["terms_months"])

        issued_at = context.random_timestamp(
            start=customer.created_at,
            end=context.reference_timestamp,
        )

        updated_at = context.reference_timestamp

        elapsed = completed_months(
            issued_at,
            updated_at,
        )

        balance = outstanding_balance_pence(
            principal,
            rate,
            term,
            elapsed,
        )

        if balance == 0:
            status = "CLOSED"

        elif (
            elapsed >= 3
            and context.random.random()
            < settings["default_probability"][customer.risk_rating]
        ):
            status = "DEFAULTED"

            paid_months = context.random.randint(
                0,
                elapsed - 1,
            )

            balance = outstanding_balance_pence(
                principal,
                rate,
                term,
                paid_months,
            )

        elif (
            elapsed >= 6
            and context.random.random() < settings["early_repayment_probability"]
        ):
            status = "CLOSED"
            balance = 0

        else:
            status = "ACTIVE"

        loan = Loan(
            loan_id=context.make_id("LON", index),
            customer_id=customer.customer_id,
            loan_type=loan_type,
            principal_pence=principal,
            interest_rate_bps=rate,
            term_months=term,
            outstanding_balance_pence=balance,
            status=status,
            issued_at=issued_at,
            updated_at=updated_at,
        )

        issues = validate_loan(loan)

        if issues:
            raise ValueError(f"Invalid generated loan {loan.loan_id}: {issues}")

        loans.append(loan)

    return loans
