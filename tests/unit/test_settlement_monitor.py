"""Controlled settlement incident experiments."""

from datetime import UTC, datetime, timedelta

import pytest

from data_generator.quality.settlement_monitor import (
    monitor_settlements,
)
from models.banking import CardPayment, Settlement
from validation.reconciliation import reconcile_settlements


@pytest.fixture
def payment():

    timestamp = datetime(2026, 12, 20, 10, tzinfo=UTC)

    return CardPayment(
        payment_id="PAY00000001",
        account_id="ACC00000001",
        merchant_id="MER00000001",
        merchant_category="RETAIL",
        amount_pence=10000,
        currency="GBP",
        payment_status="APPROVED",
        payment_timestamp=timestamp,
        ingestion_timestamp=timestamp + timedelta(seconds=5),
    )


def make_settlement(
    payment,
    status="SETTLED",
    hours=24,
    settlement_id="STL00000001",
):

    return Settlement(
        settlement_id=settlement_id,
        payment_id=payment.payment_id,
        gross_amount_pence=10000,
        fee_pence=150,
        net_amount_pence=9850,
        currency="GBP",
        settlement_status=status,
        settlement_timestamp=(payment.payment_timestamp + timedelta(hours=hours)),
    )


def reference_time(payment, hours=96):
    return payment.payment_timestamp + timedelta(hours=hours)


def test_missing_settlement(payment):
    report = monitor_settlements([payment], [], reference_time(payment))

    assert report["missing_overdue"] == 1
    assert report["issues"][0]["issue_code"] == ("MISSING_SETTLEMENT")


def test_payment_within_sla(payment):
    report = monitor_settlements([payment], [], reference_time(payment, 24))

    assert report["awaiting_settlement"] == 1
    assert report["total_issues"] == 0


def test_exact_sla_boundary(payment):
    report = monitor_settlements([payment], [], reference_time(payment, 72))

    assert report["awaiting_settlement"] == 1


def test_pending_overdue(payment):
    settlement = make_settlement(payment, "PENDING")

    report = monitor_settlements([payment], [settlement], reference_time(payment))

    assert report["pending_overdue"] == 1
    assert report["issues"][0]["issue_code"] == ("SETTLEMENT_SLA_BREACH")


def test_pending_within_sla(payment):
    settlement = make_settlement(payment, "PENDING")

    report = monitor_settlements(
        [payment],
        [settlement],
        reference_time(payment, 48),
    )

    assert report["pending_within_sla"] == 1
    assert report["total_issues"] == 0


def test_failed_settlement(payment):
    settlement = make_settlement(payment, "FAILED")

    report = monitor_settlements([payment], [settlement], reference_time(payment))

    assert report["failed_payments"] == 1
    assert report["issues"][0]["issue_code"] == ("SETTLEMENT_FAILED")


def test_completed_settlement(payment):
    settlement = make_settlement(payment)

    report = monitor_settlements([payment], [settlement], reference_time(payment))

    assert report["completed_payments"] == 1
    assert report["total_issues"] == 0


def test_late_settlement(payment):
    settlement = make_settlement(payment, hours=80)

    report = monitor_settlements([payment], [settlement], reference_time(payment))

    assert report["late_completed"] == 1


def test_duplicate_settlement(payment):

    first = make_settlement(payment)

    second = make_settlement(
        payment,
        hours=25,
        settlement_id="STL00000002",
    )

    report = monitor_settlements([payment], [first, second], reference_time(payment))

    assert report["duplicate_completed"] == 1


def test_nonapproved_payment_excluded(payment):
    declined = payment.model_copy(update={"payment_status": "DECLINED"})

    report = monitor_settlements([declined], [], reference_time(payment))

    assert report["eligible_payments"] == 0
    assert report["total_issues"] == 0


def test_future_settlement_excluded(payment):
    settlement = make_settlement(payment, hours=48)

    report = monitor_settlements(
        [payment],
        [settlement],
        reference_time(payment, 24),
    )

    assert report["awaiting_settlement"] == 1
    assert report["completed_payments"] == 0


def test_failed_then_recovered(payment):

    failed = make_settlement(payment, "FAILED")

    recovered = make_settlement(
        payment,
        hours=48,
        settlement_id="STL00000002",
    )

    report = monitor_settlements(
        [payment],
        [failed, recovered],
        reference_time(payment),
    )

    assert report["completed_payments"] == 1
    assert report["failed_payments"] == 0


def test_financial_amount_mismatch(payment):

    settlement = make_settlement(payment).model_copy(
        update={
            "gross_amount_pence": 11000,
            "net_amount_pence": 10850,
        }
    )

    report = reconcile_settlements(
        [payment.model_dump(mode="json")],
        [settlement.model_dump(mode="json")],
    )

    assert report["status"] == "FAIL"
    assert report["issues"]


def test_invalid_sla(payment):
    with pytest.raises(ValueError):
        monitor_settlements(
            [payment],
            [],
            reference_time(payment),
            sla_hours=0,
        )
