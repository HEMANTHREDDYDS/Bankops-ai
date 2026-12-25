"""Demonstrate settlement generation and reconciliation."""

from collections import Counter

from data_generator.context import GenerationContext
from data_generator.generators.accounts import generate_accounts
from data_generator.generators.branches import generate_branches
from data_generator.generators.card_payments import (
    generate_card_payments,
)
from data_generator.generators.customers import generate_customers
from data_generator.generators.loans import generate_loans
from data_generator.generators.settlements import generate_settlements
from data_generator.generators.transactions import (
    generate_transactions,
)
from data_generator.quality.settlement_monitor import (
    monitor_settlements,
)
from validation.reconciliation import reconcile_settlements
from validation.referential_integrity import validate_integrity


def main() -> None:

    context = GenerationContext()

    branches = generate_branches(context)
    customers = generate_customers(context)

    accounts = generate_accounts(context, customers, branches)

    transactions = generate_transactions(context, accounts)
    payments = generate_card_payments(context, accounts)
    loans = generate_loans(context, customers)
    settlements = generate_settlements(context, payments)

    print("=" * 60)
    print("BANKOPS AI - FINANCIAL SETTLEMENT GENERATION")
    print("=" * 60)

    print("\nSAMPLE SETTLEMENTS")

    for record in settlements[:5]:
        print(
            record.settlement_id,
            record.payment_id,
            f"Gross GBP {record.gross_amount_pence / 100:,.2f}",
            f"Fee GBP {record.fee_pence / 100:,.2f}",
            f"Net GBP {record.net_amount_pence / 100:,.2f}",
            record.settlement_status,
        )

    print("\nSETTLEMENT STATUS DISTRIBUTION")

    for status, count in Counter(
        record.settlement_status for record in settlements
    ).most_common():
        print(status, count)

    completed = [
        record for record in settlements if record.settlement_status == "SETTLED"
    ]

    gross = sum(record.gross_amount_pence for record in completed)

    fees = sum(record.fee_pence for record in completed)

    net = sum(record.net_amount_pence for record in completed)

    difference = gross - fees - net

    print("\nCOMPLETED SETTLEMENT FINANCIAL SUMMARY")

    print(f"Gross settled: GBP {gross / 100:,.2f}")
    print(f"Processing fees: GBP {fees / 100:,.2f}")
    print(f"Net settled: GBP {net / 100:,.2f}")
    print(f"Reconciliation difference: GBP {difference / 100:,.2f}")

    datasets = {
        "branches": branches,
        "customers": customers,
        "accounts": accounts,
        "transactions": transactions,
        "card_payments": payments,
        "loans": loans,
        "settlements": settlements,
    }

    records = {
        name: [record.model_dump(mode="json") for record in values]
        for name, values in datasets.items()
    }

    integrity = validate_integrity(records)

    reconciliation = reconcile_settlements(
        records["card_payments"],
        records["settlements"],
    )

    monitoring = monitor_settlements(
        payments,
        settlements,
        context.reference_timestamp,
        sla_hours=context.config["settlements"]["maximum_delay_hours"],
    )

    print("\nSETTLEMENT LIFECYCLE MONITORING")

    for key, value in monitoring.items():
        if key != "issues":
            print(f"{key}: {value}")

    print("\nOPERATIONAL INCIDENT DISTRIBUTION")

    for code, count in Counter(
        issue["issue_code"] for issue in monitoring["issues"]
    ).most_common():
        print(code, count)

    print("\nDATA QUALITY VALIDATION")

    print("Total records:", integrity["total_records"])
    print("Integrity status:", integrity["status"])
    print("Integrity issues:", integrity["total_issues"])

    print(
        "Reconciliation status:",
        reconciliation["status"],
    )

    print(
        "Reconciliation issues:",
        len(reconciliation["issues"]),
    )

    print("Total settlements:", len(settlements))

    print(
        "Unique settlement IDs:",
        len({s.settlement_id for s in settlements}),
    )

    classified = sum(
        monitoring[key]
        for key in (
            "completed_payments",
            "missing_overdue",
            "awaiting_settlement",
            "pending_overdue",
            "pending_within_sla",
            "failed_payments",
        )
    )

    assert classified == monitoring["eligible_payments"]
    assert difference == 0
    assert integrity["status"] == "PASS"
    assert reconciliation["status"] == "PASS"

    print("[PASS] Settlement references validated")
    print("[PASS] Financial reconciliation validated")
    print("[PASS] Settlement lifecycle classified")
    print("[PASS] Settlement generation completed")


if __name__ == "__main__":
    main()
