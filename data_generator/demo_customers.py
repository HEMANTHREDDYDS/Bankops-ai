"""Demonstrate synthetic banking customer generation."""

from collections import Counter
from statistics import mean

from data_generator.context import GenerationContext
from data_generator.generators.customers import (
    calculate_age,
    generate_customers,
)
from validation.business_rules import validate_customer
from validation.referential_integrity import validate_integrity


def print_distribution(
    title: str,
    values: list[str],
) -> None:
    """Display categorical counts and percentages."""

    print(f"\n{title}")

    counts = Counter(values)

    for category, count in counts.most_common():
        print(f"{category:15s} {count:5d} {count / len(values):.2%}")


def main() -> None:

    context = GenerationContext()

    customers = generate_customers(context)

    records = [customer.model_dump(mode="json") for customer in customers]

    print("=" * 60)
    print("BANKOPS AI - CUSTOMER GENERATION")
    print("=" * 60)

    print("\nSAMPLE CUSTOMERS")

    for customer in customers[:5]:
        print(
            customer.customer_id,
            customer.first_name,
            customer.last_name,
            customer.customer_segment,
            customer.risk_rating,
            customer.status,
        )

    print_distribution(
        "CUSTOMER SEGMENTS",
        [c.customer_segment for c in customers],
    )

    print_distribution(
        "CUSTOMER RISK",
        [c.risk_rating for c in customers],
    )

    print_distribution(
        "CUSTOMER STATUS",
        [c.status for c in customers],
    )

    print_distribution(
        "KYC STATUS",
        [c.kyc_status for c in customers],
    )

    ages = [
        calculate_age(
            customer.date_of_birth,
            context.reference_timestamp.date(),
        )
        for customer in customers
    ]

    print("\nDEMOGRAPHIC SUMMARY")

    print("Minimum age:", min(ages))
    print("Maximum age:", max(ages))
    print(f"Average age: {mean(ages):.2f}")

    print("\nDATASET SUMMARY")

    print("Total customers:", len(customers))

    print(
        "Unique customer IDs:",
        len({c.customer_id for c in customers}),
    )

    print(
        "Unique email addresses:",
        len({c.email for c in customers}),
    )

    business_issues = [
        (customer.customer_id, issue)
        for customer in customers
        for issue in validate_customer(customer)
    ]

    report = validate_integrity({"customers": records})

    print("\nDATA QUALITY VALIDATION")

    print("Business rule violations:", len(business_issues))
    print("Integrity status:", report["status"])
    print("Integrity issues:", report["total_issues"])

    assert not business_issues
    assert report["status"] == "PASS"

    first = generate_customers(
        GenerationContext(),
        count=100,
    )

    second = generate_customers(
        GenerationContext(),
        count=100,
    )

    assert first == second

    print("[PASS] Customer generation reproducible")
    print("[PASS] Customer business rules validated")
    print("[PASS] Customer integrity validated")
    print("[PASS] Customer generation completed")


if __name__ == "__main__":
    main()
