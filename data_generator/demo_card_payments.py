"""Demonstrate synthetic card payment generation."""

from collections import Counter
from statistics import median

from data_generator.context import GenerationContext
from data_generator.generators.accounts import generate_accounts
from data_generator.generators.branches import generate_branches
from data_generator.generators.card_payments import (
    generate_card_payments,
    generate_merchant_registry,
)
from data_generator.generators.customers import generate_customers
from data_generator.generators.transactions import (
    generate_transactions,
)
from validation.business_rules import validate_card_payment
from validation.referential_integrity import validate_integrity


def main() -> None:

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

    payments = generate_card_payments(
        context,
        accounts,
    )

    registry = generate_merchant_registry(context)

    print("=" * 60)
    print("BANKOPS AI - CARD PAYMENT GENERATION")
    print("=" * 60)

    print("\nSAMPLE PAYMENTS")

    for payment in payments[:5]:
        print(
            payment.payment_id,
            payment.account_id,
            payment.merchant_id,
            payment.merchant_category,
            f"GBP {payment.amount_pence / 100:,.2f}",
            payment.payment_status,
        )

    print("\nPAYMENT STATUS")

    statuses = Counter(p.payment_status for p in payments)

    for status, count in statuses.most_common():
        print(f"{status:15s} {count:6d} {count / len(payments):.2%}")

    print("\nMERCHANT CATEGORY DISTRIBUTION")

    for category, count in Counter(p.merchant_category for p in payments).most_common():
        print(f"{category:15s} {count:6d} {count / len(payments):.2%}")

    approved = [p for p in payments if p.payment_status == "APPROVED"]

    amounts = [p.amount_pence for p in payments]

    print("\nMONETARY SUMMARY")

    print(f"Minimum: GBP {min(amounts) / 100:,.2f}")
    print(f"Maximum: GBP {max(amounts) / 100:,.2f}")
    print(f"Median: GBP {median(amounts) / 100:,.2f}")

    print(f"Gross attempted value: GBP {sum(amounts) / 100:,.2f}")

    print(
        f"Approved payment value: GBP "
        f"{sum(p.amount_pence for p in approved) / 100:,.2f}"
    )

    print("\nSETTLEMENT ELIGIBILITY")

    print("Eligible payments:", len(approved))

    print(
        "Ineligible payments:",
        len(payments) - len(approved),
    )

    print("\nDATASET SUMMARY")

    print("Total payments:", len(payments))

    print(
        "Unique payment IDs:",
        len({p.payment_id for p in payments}),
    )

    print("Registered merchants:", len(registry))

    print(
        "Merchants with payments:",
        len({p.merchant_id for p in payments}),
    )

    datasets = {
        "branches": branches,
        "customers": customers,
        "accounts": accounts,
        "transactions": transactions,
        "card_payments": payments,
    }

    records = {
        name: [record.model_dump(mode="json") for record in values]
        for name, values in datasets.items()
    }

    report = validate_integrity(records)

    business_issues = [
        issue for payment in payments for issue in validate_card_payment(payment)
    ]

    merchant_issues = sum(
        registry.get(payment.merchant_id) != payment.merchant_category
        for payment in payments
    )

    print("\nDATA QUALITY VALIDATION")

    print("Total records:", report["total_records"])
    print("Integrity status:", report["status"])
    print("Integrity issues:", report["total_issues"])
    print("Business rule violations:", len(business_issues))
    print("Merchant mapping violations:", merchant_issues)

    assert report["status"] == "PASS"
    assert not business_issues
    assert merchant_issues == 0

    print("[PASS] Payment account references validated")
    print("[PASS] Merchant mappings validated")
    print("[PASS] Payment business rules validated")
    print("[PASS] Card payment generation completed")


if __name__ == "__main__":
    main()
