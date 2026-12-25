"""Test financial settlement reconciliation."""

import pytest

from validation.reconciliation import reconcile_settlements


@pytest.fixture
def payments():
    """Create synthetic payment records."""
    return [
        {
            "payment_id": "PAY001",
            "amount_pence": 100000,
            "currency": "GBP",
            "payment_status": "APPROVED",
        }
    ]


@pytest.fixture
def settlements():
    """Create synthetic settlement records."""
    return [
        {
            "settlement_id": "SET001",
            "payment_id": "PAY001",
            "gross_amount_pence": 100000,
            "fee_pence": 1500,
            "net_amount_pence": 98500,
            "currency": "GBP",
            "settlement_status": "SETTLED",
        }
    ]


def get_errors(report):
    """Extract reconciliation error codes."""
    return {error for issue in report["issues"] for error in issue["errors"]}


def test_valid_reconciliation(payments, settlements):
    report = reconcile_settlements(payments, settlements)

    assert report["status"] == "PASS"
    assert report["matched_records"] == 1


def test_missing_payment(payments, settlements):
    settlements[0]["payment_id"] = "PAY999"

    report = reconcile_settlements(payments, settlements)

    assert "PAYMENT_NOT_FOUND" in get_errors(report)


def test_gross_amount_mismatch(payments, settlements):
    settlements[0]["gross_amount_pence"] = 110000

    report = reconcile_settlements(payments, settlements)

    assert "GROSS_AMOUNT_MISMATCH" in get_errors(report)


def test_net_amount_mismatch(payments, settlements):
    settlements[0]["net_amount_pence"] = 99000

    report = reconcile_settlements(payments, settlements)

    assert "NET_AMOUNT_MISMATCH" in get_errors(report)


def test_declined_payment_settlement(payments, settlements):
    payments[0]["payment_status"] = "DECLINED"

    report = reconcile_settlements(payments, settlements)

    assert "PAYMENT_NOT_APPROVED" in get_errors(report)


def test_currency_mismatch(payments, settlements):
    settlements[0]["currency"] = "USD"

    report = reconcile_settlements(payments, settlements)

    assert "CURRENCY_MISMATCH" in get_errors(report)


def test_duplicate_settlement(payments, settlements):
    settlements.append(
        {
            **settlements[0],
            "settlement_id": "SET002",
        }
    )

    report = reconcile_settlements(payments, settlements)

    assert "DUPLICATE_SETTLEMENT" in get_errors(report)


def test_invalid_fee(payments, settlements):
    settlements[0]["fee_pence"] = 150000

    report = reconcile_settlements(payments, settlements)

    assert "INVALID_SETTLEMENT_FEE" in get_errors(report)


def test_ambiguous_payment(payments, settlements):
    payments.append(dict(payments[0]))

    report = reconcile_settlements(payments, settlements)

    assert "AMBIGUOUS_PAYMENT_REFERENCE" in get_errors(report)
