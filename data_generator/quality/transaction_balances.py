"""Replay synthetic transactions and reconcile balances."""

from models.banking import Account, Transaction


def reconcile_transaction_balances(
    accounts: list[Account],
    transactions: list[Transaction],
) -> dict:
    """Independently validate transaction balance movements."""

    account_index = {account.account_id: account for account in accounts}

    balances = {
        account.account_id: account.opening_balance_pence for account in accounts
    }

    opening_total = sum(balances.values())

    credits = 0
    debits = 0
    issues = []

    ordered = sorted(
        transactions,
        key=lambda transaction: (
            transaction.transaction_timestamp,
            transaction.transaction_id,
        ),
    )

    for transaction in ordered:
        account = account_index.get(transaction.account_id)

        if account is None:
            issues.append(
                {
                    "transaction_id": transaction.transaction_id,
                    "code": "ACCOUNT_NOT_FOUND",
                }
            )
            continue

        if transaction.transaction_timestamp < account.opened_at:
            issues.append(
                {
                    "transaction_id": transaction.transaction_id,
                    "code": "TRANSACTION_BEFORE_ACCOUNT_OPENING",
                }
            )

        if transaction.status != "SUCCESS":
            continue

        if account.status != "ACTIVE":
            issues.append(
                {
                    "transaction_id": transaction.transaction_id,
                    "code": "RESTRICTED_ACCOUNT_SUCCESS",
                }
            )

        if transaction.direction == "CREDIT":
            credits += transaction.amount_pence

            balances[transaction.account_id] += transaction.amount_pence

        else:
            debits += transaction.amount_pence

            balances[transaction.account_id] -= transaction.amount_pence

        balance = balances[transaction.account_id]

        if balance < 0:
            issues.append(
                {
                    "transaction_id": transaction.transaction_id,
                    "code": "NEGATIVE_ACCOUNT_BALANCE",
                }
            )

        if balance > 2**63 - 1:
            issues.append(
                {
                    "transaction_id": transaction.transaction_id,
                    "code": "ACCOUNT_BALANCE_OVERFLOW",
                }
            )

    closing_total = sum(balances.values())

    expected_total = opening_total + credits - debits

    difference = closing_total - expected_total

    if difference != 0:
        issues.append(
            {
                "code": "BALANCE_RECONCILIATION_MISMATCH",
            }
        )

    return {
        "status": "PASS" if not issues else "FAIL",
        "opening_balance_pence": opening_total,
        "successful_credits_pence": credits,
        "successful_debits_pence": debits,
        "closing_balance_pence": closing_total,
        "expected_closing_balance_pence": expected_total,
        "difference_pence": difference,
        "negative_balance_accounts": sum(balance < 0 for balance in balances.values()),
        "total_issues": len(issues),
        "issues": issues,
        "account_balances": balances,
    }
