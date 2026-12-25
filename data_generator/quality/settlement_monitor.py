"""Monitor payment-to-settlement lifecycle and SLA."""

from collections import defaultdict
from datetime import datetime, timedelta

from models.banking import CardPayment, Settlement


def monitor_settlements(
    payments: list[CardPayment],
    settlements: list[Settlement],
    reference_timestamp: datetime,
    sla_hours: int = 72,
) -> dict:
    """Classify settlement lifecycle and SLA exceptions."""

    if type(sla_hours) is not int or sla_hours <= 0:
        raise ValueError("SLA hours must be positive")

    index = defaultdict(list)

    for settlement in settlements:
        index[settlement.payment_id].append(settlement)

    report = {
        "eligible_payments": 0,
        "completed_payments": 0,
        "missing_overdue": 0,
        "awaiting_settlement": 0,
        "pending_overdue": 0,
        "pending_within_sla": 0,
        "failed_payments": 0,
        "late_completed": 0,
        "duplicate_completed": 0,
        "issues": [],
    }

    for payment in payments:
        if payment.payment_status != "APPROVED":
            continue

        if payment.payment_timestamp > reference_timestamp:
            continue

        report["eligible_payments"] += 1

        deadline = payment.payment_timestamp + timedelta(hours=sla_hours)

        overdue = reference_timestamp > deadline

        records = [
            record
            for record in index[payment.payment_id]
            if record.settlement_timestamp <= reference_timestamp
        ]

        completed = [
            record for record in records if record.settlement_status == "SETTLED"
        ]

        issue_codes = []

        if completed:
            report["completed_payments"] += 1

            if len(completed) > 1:
                report["duplicate_completed"] += 1
                issue_codes.append("DUPLICATE_SETTLEMENT")

            first_completion = min(record.settlement_timestamp for record in completed)

            if first_completion > deadline:
                report["late_completed"] += 1
                issue_codes.append("LATE_SETTLEMENT")

        elif not records:
            if overdue:
                report["missing_overdue"] += 1
                issue_codes.append("MISSING_SETTLEMENT")
            else:
                report["awaiting_settlement"] += 1

        else:
            latest = max(
                records,
                key=lambda record: record.settlement_timestamp,
            )

            if latest.settlement_status == "FAILED":
                report["failed_payments"] += 1
                issue_codes.append("SETTLEMENT_FAILED")

            elif overdue:
                report["pending_overdue"] += 1
                issue_codes.append("SETTLEMENT_SLA_BREACH")

            else:
                report["pending_within_sla"] += 1

        for code in issue_codes:
            report["issues"].append(
                {
                    "payment_id": payment.payment_id,
                    "issue_code": code,
                    "amount_pence": payment.amount_pence,
                    "deadline": deadline.isoformat(),
                }
            )

    report["total_issues"] = len(report["issues"])

    return report
