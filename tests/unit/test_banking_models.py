"""Automated regression tests for banking models."""

import pytest
from pydantic import ValidationError

from models.banking import (
    MODEL_REGISTRY,
    Customer,
    CustomerChange,
    Settlement,
    Transaction,
)
from validation.validate_models import validate_model_contracts


@pytest.fixture
def transaction_record():
    """Return a valid synthetic transaction."""
    return {
        "transaction_id": "TXN001",
        "account_id": "ACC001",
        "transaction_type": "DEPOSIT",
        "direction": "CREDIT",
        "amount_pence": 100000,
        "currency": "GBP",
        "status": "SUCCESS",
        "channel": "MOBILE",
        "transaction_timestamp": "2026-12-24T10:00:00Z",
        "ingestion_timestamp": "2026-12-24T10:00:05Z",
    }


@pytest.fixture
def customer_record():
    """Return a valid synthetic customer."""
    return {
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
        "updated_at": "2026-01-01T00:00:00Z",
    }


@pytest.fixture
def settlement_record():
    """Return a valid synthetic settlement."""
    return {
        "settlement_id": "SET001",
        "payment_id": "PAY001",
        "gross_amount_pence": 100000,
        "fee_pence": 1500,
        "net_amount_pence": 98500,
        "currency": "GBP",
        "settlement_status": "SETTLED",
        "settlement_timestamp": "2026-12-24T12:00:00Z",
    }


def make_cdc_event(**changes):
    """Create a synthetic CDC event."""
    record = {
        "event_id": "EVT001",
        "customer_id": "CUS001",
        "operation": "INSERT",
        "event_sequence": 1,
        "before": None,
        "after": None,
        "event_timestamp": "2026-12-24T10:00:00Z",
        "ingestion_timestamp": "2026-12-24T10:00:05Z",
    }

    return {**record, **changes}


def test_model_registry():
    assert len(MODEL_REGISTRY) == 8


def test_model_field_count():
    assert sum(len(model.model_fields) for model in MODEL_REGISTRY.values()) == 71


def test_model_contract_consistency():
    assert validate_model_contracts() == []


def test_valid_transaction(transaction_record):
    model = Transaction.model_validate(transaction_record)

    assert model.amount_pence == 100000
    assert model.currency == "GBP"


@pytest.mark.parametrize(
    "amount",
    [-1, 0, 10.5, True, "100", None, 2**63],
)
def test_invalid_transaction_amount(
    transaction_record,
    amount,
):
    transaction_record["amount_pence"] = amount

    with pytest.raises(ValidationError):
        Transaction.model_validate(transaction_record)


def test_invalid_transaction_direction(transaction_record):
    transaction_record["direction"] = "DEBIT"

    with pytest.raises(ValidationError):
        Transaction.model_validate(transaction_record)


def test_invalid_transaction_currency(transaction_record):
    transaction_record["currency"] = "USD"

    with pytest.raises(ValidationError):
        Transaction.model_validate(transaction_record)


def test_unexpected_transaction_field(transaction_record):
    transaction_record["unexpected"] = "invalid"

    with pytest.raises(ValidationError):
        Transaction.model_validate(transaction_record)


def test_valid_customer(customer_record):
    customer = Customer.model_validate(customer_record)

    assert customer.customer_id == "CUS001"


def test_valid_settlement(settlement_record):
    settlement = Settlement.model_validate(settlement_record)

    assert settlement.net_amount_pence == 98500


def test_invalid_settlement_net(settlement_record):
    settlement_record["net_amount_pence"] = 99000

    with pytest.raises(ValidationError):
        Settlement.model_validate(settlement_record)


def test_invalid_settlement_fee(settlement_record):
    settlement_record["fee_pence"] = 150000

    with pytest.raises(ValidationError):
        Settlement.model_validate(settlement_record)


def test_valid_cdc_insert(customer_record):
    event = make_cdc_event(after=customer_record)

    model = CustomerChange.model_validate(event)

    assert model.operation == "INSERT"
    assert model.before is None
    assert model.after is not None


def test_valid_cdc_update(customer_record):
    updated = {
        **customer_record,
        "risk_rating": "HIGH",
    }

    event = make_cdc_event(
        operation="UPDATE",
        before=customer_record,
        after=updated,
        event_sequence=2,
    )

    model = CustomerChange.model_validate(event)

    assert model.before.risk_rating == "LOW"
    assert model.after.risk_rating == "HIGH"


def test_valid_cdc_delete(customer_record):
    event = make_cdc_event(
        operation="DELETE",
        before=customer_record,
        after=None,
        event_sequence=3,
    )

    model = CustomerChange.model_validate(event)

    assert model.after is None


def test_invalid_cdc_insert(customer_record):
    event = make_cdc_event(
        before=customer_record,
        after=customer_record,
    )

    with pytest.raises(ValidationError):
        CustomerChange.model_validate(event)


def test_invalid_cdc_update(customer_record):
    event = make_cdc_event(
        operation="UPDATE",
        after=customer_record,
    )

    with pytest.raises(ValidationError):
        CustomerChange.model_validate(event)


def test_invalid_cdc_delete(customer_record):
    event = make_cdc_event(
        operation="DELETE",
        before=customer_record,
        after=customer_record,
    )

    with pytest.raises(ValidationError):
        CustomerChange.model_validate(event)


def test_cdc_customer_id_mismatch(customer_record):
    event = make_cdc_event(
        customer_id="CUS999",
        after=customer_record,
    )

    with pytest.raises(ValidationError):
        CustomerChange.model_validate(event)


def test_invalid_cdc_sequence(customer_record):
    event = make_cdc_event(
        after=customer_record,
        event_sequence=0,
    )

    with pytest.raises(ValidationError):
        CustomerChange.model_validate(event)
