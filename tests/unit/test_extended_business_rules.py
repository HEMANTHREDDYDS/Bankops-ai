"""Extended NovaBank business rule tests."""

from models.banking import Account, CardPayment, Customer
from validation.business_rules import (
    validate_account,
    validate_card_payment,
    validate_customer,
)


def make_customer(**changes):
    """Create a synthetic customer."""
    record = {
        "customer_id": "CUS001",
        "first_name": "Test",
        "last_name": "Customer",
        "email": "customer@example.com",
        "date_of_birth": "1990-01-01",
        "customer_segment": "RETAIL",
        "risk_rating": "LOW",
        "kyc_status": "VERIFIED",
        "status": "ACTIVE",
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-12-24T00:00:00Z",
    }

    return Customer.model_validate({**record, **changes})


def make_account(**changes):
    """Create a synthetic account."""
    record = {
        "account_id": "ACC001",
        "customer_id": "CUS001",
        "branch_id": "BR001",
        "account_type": "CURRENT",
        "currency": "GBP",
        "opening_balance_pence": 100000,
        "status": "ACTIVE",
        "opened_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-12-24T00:00:00Z",
    }

    return Account.model_validate({**record, **changes})


def make_payment(**changes):
    """Create a synthetic card payment."""
    record = {
        "payment_id": "PAY001",
        "account_id": "ACC001",
        "merchant_id": "MER001",
        "merchant_category": "GROCERY",
        "amount_pence": 5000,
        "currency": "GBP",
        "payment_status": "APPROVED",
        "payment_timestamp": "2026-12-24T10:00:00Z",
        "ingestion_timestamp": "2026-12-24T10:00:05Z",
    }

    return CardPayment.model_validate({**record, **changes})


def test_valid_customer():
    assert validate_customer(make_customer()) == []


def test_underage_customer():
    customer = make_customer(date_of_birth="2015-01-01")

    assert "CUSTOMER_MINIMUM_AGE" in validate_customer(customer)


def test_invalid_customer_age():
    customer = make_customer(date_of_birth="1800-01-01")

    assert "CUSTOMER_INVALID_AGE" in validate_customer(customer)


def test_unverified_active_customer():
    customer = make_customer(kyc_status="PENDING")

    assert "CUSTOMER_KYC_NOT_VERIFIED" in validate_customer(customer)


def test_customer_timestamp_order():
    customer = make_customer(updated_at="2025-01-01T00:00:00Z")

    assert "CUSTOMER_TIMESTAMP_ORDER" in validate_customer(customer)


def test_valid_account():
    assert validate_account(make_account()) == []


def test_account_timestamp_order():
    account = make_account(updated_at="2025-01-01T00:00:00Z")

    assert "ACCOUNT_TIMESTAMP_ORDER" in validate_account(account)


def test_valid_payment():
    assert validate_card_payment(make_payment()) == []


def test_payment_timestamp_order():
    payment = make_payment(ingestion_timestamp="2026-12-24T09:00:00Z")

    assert "PAYMENT_TIMESTAMP_ORDER" in validate_card_payment(payment)
