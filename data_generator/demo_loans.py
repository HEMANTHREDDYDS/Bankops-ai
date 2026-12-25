"""Demonstrate synthetic banking loan generation."""

from collections import Counter
from statistics import mean, median

from data_generator.context import GenerationContext
from data_generator.generators.accounts import generate_accounts
from data_generator.generators.branches import generate_branches
from data_generator.generators.card_payments import (
    generate_card_payments,
)
from data_generator.generators.customers import generate_customers
from data_generator.generators.loans import generate_loans
from data_generator.generators.transactions import (
    generate_transactions,
)
from validation.business_rules import validate_loan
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

    loans = generate_loans(
        context,
        customers,
    )

    print("=" * 60)
    print("BANKOPS AI - LOAN GENERATION")
    print("=" * 60)

    print("\nSAMPLE LOANS")

    for loan in loans[:5]:
        print(
            loan.loan_id,
            loan.customer_id,
            loan.loan_type,
            f"GBP {loan.principal_pence / 100:,.2f}",
            f"{loan.interest_rate_bps / 100:.2f}%",
            loan.status,
        )

    print("\nLOAN PRODUCT DISTRIBUTION")

    for product, count in Counter(loan.loan_type for loan in loans).most_common():
        print(f"{product:15s} {count:5d} {count / len(loans):.2%}")

    print("\nLOAN STATUS DISTRIBUTION")

    for status, count in Counter(loan.status for loan in loans).most_common():
        print(f"{status:15s} {count:5d} {count / len(loans):.2%}")

    principal = sum(loan.principal_pence for loan in loans)

    outstanding = sum(loan.outstanding_balance_pence for loan in loans)

    defaulted = [loan for loan in loans if loan.status == "DEFAULTED"]

    print("\nLOAN PORTFOLIO SUMMARY")

    print(f"Total principal: GBP {principal / 100:,.2f}")

    print(f"Outstanding principal: GBP {outstanding / 100:,.2f}")

    print(f"Principal repaid: GBP {(principal - outstanding) / 100:,.2f}")

    print(
        f"Median loan principal: GBP "
        f"{median(loan.principal_pence for loan in loans) / 100:,.2f}"
    )

    print(
        f"Average interest rate: "
        f"{mean(loan.interest_rate_bps for loan in loans) / 100:.2f}%"
    )

    print(f"Average term: {mean(loan.term_months for loan in loans):.2f} months")

    print("\nCREDIT RISK SUMMARY")

    print("Defaulted loans:", len(defaulted))

    print(f"Defaulted loan percentage: {len(defaulted) / len(loans):.2%}")

    print(
        "Defaulted outstanding principal: GBP "
        f"{sum(loan.outstanding_balance_pence for loan in defaulted) / 100:,.2f}"
    )

    print("\nDATASET SUMMARY")

    print("Total loans:", len(loans))

    print(
        "Unique loan IDs:",
        len({loan.loan_id for loan in loans}),
    )

    print(
        "Unique borrowers:",
        len({loan.customer_id for loan in loans}),
    )

    datasets = {
        "branches": branches,
        "customers": customers,
        "accounts": accounts,
        "transactions": transactions,
        "card_payments": payments,
        "loans": loans,
    }

    records = {
        name: [record.model_dump(mode="json") for record in values]
        for name, values in datasets.items()
    }

    report = validate_integrity(records)

    business_issues = [issue for loan in loans for issue in validate_loan(loan)]

    balance_issues = sum(
        not (0 <= loan.outstanding_balance_pence <= loan.principal_pence)
        or (loan.status == "CLOSED" and loan.outstanding_balance_pence != 0)
        or (loan.status != "CLOSED" and loan.outstanding_balance_pence == 0)
        for loan in loans
    )

    customer_index = {customer.customer_id: customer for customer in customers}

    eligibility_issues = sum(
        customer_index[loan.customer_id].status != "ACTIVE"
        or customer_index[loan.customer_id].kyc_status != "VERIFIED"
        or loan.issued_at < customer_index[loan.customer_id].created_at
        or (
            loan.loan_type == "BUSINESS"
            and customer_index[loan.customer_id].customer_segment != "BUSINESS"
        )
        for loan in loans
    )

    print("\nDATA QUALITY VALIDATION")

    print("Total records:", report["total_records"])
    print("Integrity status:", report["status"])
    print("Integrity issues:", report["total_issues"])
    print("Business rule violations:", len(business_issues))
    print("Loan balance violations:", balance_issues)
    print("Customer eligibility violations:", eligibility_issues)

    assert report["status"] == "PASS"
    assert not business_issues
    assert balance_issues == 0
    assert eligibility_issues == 0

    print("[PASS] Loan customer references validated")
    print("[PASS] Loan balances validated")
    print("[PASS] Loan business rules validated")
    print("[PASS] Loan generation completed")


if __name__ == "__main__":
    main()
