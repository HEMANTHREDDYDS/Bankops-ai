"""Test NovaBank business rules."""

from models.banking import Loan, Transaction
from validation.business_rules import (
    validate_loan,
    validate_transaction,
)


def make_transaction(**changes):
    """Create a synthetic transaction fixture."""
    record = {
        "transaction_id": "TXN001",
        "account_id": "ACC001",
        "transaction_type": "DEPOSIT",
        "direction": "CREDIT",
        "amount_pence": 10000,
        "currency": "GBP",
        "status": "SUCCESS",
        "channel": "MOBILE",
        "transaction_timestamp": "2026-12-24T10:00:00Z",
        "ingestion_timestamp": "2026-12-24T10:00:05Z",
    }

    return Transaction.model_validate({**record, **changes})


def make_loan(**changes):
    """Create a synthetic loan fixture."""
    record = {
        "loan_id": "LOAN001",
        "customer_id": "CUS001",
        "loan_type": "PERSONAL",
        "principal_pence": 1000000,
        "interest_rate_bps": 525,
        "term_months": 60,
        "outstanding_balance_pence": 500000,
        "status": "ACTIVE",
        "issued_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-12-24T00:00:00Z",
    }

    return Loan.model_validate({**record, **changes})


def test_valid_transaction():
    assert validate_transaction(make_transaction()) == []


def test_transaction_timestamp_order():
    transaction = make_transaction(ingestion_timestamp="2026-12-24T09:00:00Z")

    assert "TRANSACTION_TIMESTAMP_ORDER" in validate_transaction(transaction)


def test_valid_active_loan():
    assert validate_loan(make_loan()) == []


def test_valid_closed_loan():
    loan = make_loan(
        status="CLOSED",
        outstanding_balance_pence=0,
    )

    assert validate_loan(loan) == []


def test_closed_loan_with_balance():
    loan = make_loan(status="CLOSED")

    assert "CLOSED_LOAN_HAS_BALANCE" in validate_loan(loan)


def test_invalid_loan_timestamp_order():
    loan = make_loan(updated_at="2025-01-01T00:00:00Z")

    assert "LOAN_TIMESTAMP_ORDER" in validate_loan(loan)
