"""Demonstrate relational banking account generation."""

from collections import Counter
from statistics import median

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
from validation.business_rules import validate_account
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

    print("=" * 60)
    print("BANKOPS AI - ACCOUNT GENERATION")
    print("=" * 60)

    print("\nSAMPLE ACCOUNTS")

    for account in accounts[:5]:
        print(
            account.account_id,
            account.customer_id,
            account.branch_id,
            account.account_type,
            f"GBP {account.opening_balance_pence / 100:,.2f}",
            account.status,
        )

    print("\nACCOUNT TYPES")

    for category, count in Counter(a.account_type for a in accounts).most_common():
        print(category, count)

    print("\nACCOUNT STATUS")

    for status, count in Counter(a.status for a in accounts).most_common():
        print(status, count)

    print("\nOPENING BALANCE SUMMARY")

    balances = [account.opening_balance_pence for account in accounts]

    print(f"Minimum: GBP {min(balances) / 100:,.2f}")
    print(f"Maximum: GBP {max(balances) / 100:,.2f}")
    print(f"Median: GBP {median(balances) / 100:,.2f}")
    print(f"Total: GBP {sum(balances) / 100:,.2f}")

    print("\nCUSTOMER ACCOUNT COVERAGE")

    account_counts = Counter(account.customer_id for account in accounts)

    print("Customers:", len(customers))
    print("Customers with accounts:", len(account_counts))
    print("Total accounts:", len(accounts))

    print(
        "Unique account IDs:",
        len({a.account_id for a in accounts}),
    )

    print(
        "Average accounts per customer:",
        len(accounts) / len(customers),
    )

    datasets = {
        "branches": [b.model_dump(mode="json") for b in branches],
        "customers": [c.model_dump(mode="json") for c in customers],
        "accounts": [a.model_dump(mode="json") for a in accounts],
    }

    report = validate_integrity(datasets)

    business_issues = [
        issue for account in accounts for issue in validate_account(account)
    ]

    customer_index = {customer.customer_id: customer for customer in customers}

    branch_index = {branch.branch_id: branch for branch in branches}

    temporal_violations = sum(
        account.opened_at
        < max(
            customer_index[account.customer_id].created_at,
            branch_index[account.branch_id].created_at,
        )
        for account in accounts
    )

    print("\nDATA QUALITY VALIDATION")

    print("Total records:", report["total_records"])
    print("Integrity status:", report["status"])
    print("Integrity issues:", report["total_issues"])
    print("Business rule violations:", len(business_issues))
    print("Temporal violations:", temporal_violations)

    assert report["status"] == "PASS"
    assert not business_issues
    assert temporal_violations == 0

    print("[PASS] Customer references validated")
    print("[PASS] Branch references validated")
    print("[PASS] Account timestamps validated")
    print("[PASS] Account generation completed")


if __name__ == "__main__":
    main()
