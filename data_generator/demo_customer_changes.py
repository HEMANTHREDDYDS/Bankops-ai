"""Demonstrate customer CDC generation and replay."""

from collections import Counter

from data_generator.context import GenerationContext
from data_generator.generators.accounts import generate_accounts
from data_generator.generators.branches import generate_branches
from data_generator.generators.card_payments import (
    generate_card_payments,
)
from data_generator.generators.customer_changes import (
    generate_customer_changes,
)
from data_generator.generators.customers import generate_customers
from data_generator.generators.loans import generate_loans
from data_generator.generators.settlements import generate_settlements
from data_generator.generators.transactions import (
    generate_transactions,
)
from data_generator.quality.cdc_replay import replay_customer_changes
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

    events = generate_customer_changes(context, customers)

    current = replay_customer_changes(customers, events)

    operations = Counter(event.operation for event in events)

    print("=" * 60)
    print("BANKOPS AI - CUSTOMER CHANGE DATA CAPTURE")
    print("=" * 60)

    print("\nSAMPLE CDC EVENTS")

    for event in events[:5]:
        print(
            event.event_id,
            event.customer_id,
            event.operation,
            event.event_sequence,
            event.event_timestamp,
        )

    print("\nCDC OPERATION DISTRIBUTION")

    for operation in ("INSERT", "UPDATE", "DELETE"):
        print(operation, operations[operation])

    print("\nSAMPLE CUSTOMER UPDATE")

    for event in events:
        if event.operation == "UPDATE":
            print("Customer:", event.customer_id)
            print("Before risk:", event.before.risk_rating)
            print("After risk:", event.after.risk_rating)
            print("Sequence:", event.event_sequence)
            break

    print("\nEVENT TIMELINE")

    if events:
        print("First event:", events[0].event_timestamp)
        print("Last event:", events[-1].event_timestamp)

        delays = [
            (event.ingestion_timestamp - event.event_timestamp).total_seconds()
            for event in events
        ]

        print("Minimum ingestion delay:", min(delays))
        print("Maximum ingestion delay:", max(delays))

    print("\nCUSTOMER STATE RECONCILIATION")

    expected = len(customers) + operations["INSERT"] - operations["DELETE"]

    print("Initial customers:", len(customers))
    print("Inserted customers:", operations["INSERT"])
    print("Updated events:", operations["UPDATE"])
    print("Deleted customers:", operations["DELETE"])
    print("Expected current customers:", expected)
    print("Actual current customers:", len(current))
    print("Difference:", len(current) - expected)

    datasets = {
        "branches": branches,
        "customers": customers,
        "accounts": accounts,
        "transactions": transactions,
        "card_payments": payments,
        "loans": loans,
        "settlements": settlements,
        "customer_changes": events,
    }

    records = {
        name: [record.model_dump(mode="json") for record in values]
        for name, values in datasets.items()
    }

    report = validate_integrity(records)

    unique_events = len({event.event_id for event in events})

    sequences = [event.event_sequence for event in events]

    print("\nDATA QUALITY VALIDATION")

    print("Total CDC events:", len(events))
    print("Unique event IDs:", unique_events)
    print("Total banking records:", report["total_records"])
    print("Integrity status:", report["status"])
    print("Integrity issues:", report["total_issues"])

    assert len(current) == expected
    assert unique_events == len(events)
    assert sequences == list(range(1, len(events) + 1))
    assert report["status"] == "PASS"

    print("[PASS] CDC event sequencing validated")
    print("[PASS] Before and after snapshots validated")
    print("[PASS] Customer state replay validated")
    print("[PASS] Customer counts reconciled")
    print("[PASS] CDC generation completed")


if __name__ == "__main__":
    main()
