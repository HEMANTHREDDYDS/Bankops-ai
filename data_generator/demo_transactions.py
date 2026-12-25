"""Demonstrate synthetic banking transaction generation."""

from collections import Counter
from statistics import median

from data_generator.context import GenerationContext
from data_generator.generators.accounts import generate_accounts
from data_generator.generators.branches import generate_branches
from data_generator.generators.customers import generate_customers
from data_generator.generators.transactions import (
    generate_transactions,
)
from data_generator.quality.transaction_balances import (
    reconcile_transaction_balances,
)
from validation.referential_integrity import validate_integrity


def print_distribution(
    title: str,
    values: list[str],
) -> None:

    print(f"\n{title}")

    for category, count in Counter(values).most_common():
        print(f"{category:15s} {count:6d} {count / len(values):.2%}")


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

    print("=" * 60)
    print("BANKOPS AI - TRANSACTION GENERATION")
    print("=" * 60)

    print("\nSAMPLE TRANSACTIONS")

    for transaction in transactions[:5]:
        print(
            transaction.transaction_id,
            transaction.account_id,
            transaction.transaction_type,
            transaction.direction,
            f"GBP {transaction.amount_pence / 100:,.2f}",
            transaction.status,
        )

    print_distribution(
        "TRANSACTION TYPES",
        [t.transaction_type for t in transactions],
    )

    print_distribution(
        "TRANSACTION STATUS",
        [t.status for t in transactions],
    )

    print_distribution(
        "TRANSACTION CHANNELS",
        [t.channel for t in transactions],
    )

    print_distribution(
        "TRANSACTION DIRECTIONS",
        [t.direction for t in transactions],
    )

    amounts = [t.amount_pence for t in transactions]

    print("\nMONETARY SUMMARY")

    print(f"Minimum: GBP {min(amounts) / 100:,.2f}")
    print(f"Maximum: GBP {max(amounts) / 100:,.2f}")
    print(f"Median: GBP {median(amounts) / 100:,.2f}")
    print(f"Gross attempted value: GBP {sum(amounts) / 100:,.2f}")

    print("\nEVENT TIME SUMMARY")

    print(
        "First event:",
        transactions[0].transaction_timestamp,
    )

    print(
        "Last event:",
        transactions[-1].transaction_timestamp,
    )

    delays = [
        (t.ingestion_timestamp - t.transaction_timestamp).total_seconds()
        for t in transactions
    ]

    print("Minimum ingestion delay:", min(delays))
    print("Maximum ingestion delay:", max(delays))

    print("\nDATASET SUMMARY")

    print("Total transactions:", len(transactions))

    print(
        "Unique transaction IDs:",
        len({t.transaction_id for t in transactions}),
    )

    print(
        "Accounts with transaction attempts:",
        len({t.account_id for t in transactions}),
    )

    datasets = {
        "branches": [b.model_dump(mode="json") for b in branches],
        "customers": [c.model_dump(mode="json") for c in customers],
        "accounts": [a.model_dump(mode="json") for a in accounts],
        "transactions": [t.model_dump(mode="json") for t in transactions],
    }

    integrity = validate_integrity(datasets)

    print("\nINTEGRITY VALIDATION")

    print("Total records:", integrity["total_records"])
    print("Status:", integrity["status"])
    print("Issues:", integrity["total_issues"])

    report = reconcile_transaction_balances(
        accounts,
        transactions,
    )

    print("\nFINANCIAL RECONCILIATION")

    monetary_fields = (
        "opening_balance_pence",
        "successful_credits_pence",
        "successful_debits_pence",
        "closing_balance_pence",
        "expected_closing_balance_pence",
        "difference_pence",
    )

    for field in monetary_fields:
        print(f"{field}: GBP {report[field] / 100:,.2f}")

    print(
        "Negative balance accounts:",
        report["negative_balance_accounts"],
    )

    print("Financial issues:", report["total_issues"])
    print("Reconciliation status:", report["status"])

    assert integrity["status"] == "PASS"
    assert report["status"] == "PASS"

    print("\n[PASS] Transaction integrity validated")
    print("[PASS] Financial balances reconciled")
    print("[PASS] Transaction generation completed")


if __name__ == "__main__":
    main()
