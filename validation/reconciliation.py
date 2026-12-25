"""NovaBank financial settlement reconciliation."""

from collections import Counter


def reconcile_settlements(
    payments: list[dict],
    settlements: list[dict],
) -> dict:
    """Reconcile payment gateway and settlement records."""
    issues = []

    payment_counts = Counter(payment["payment_id"] for payment in payments)

    payment_index = {payment["payment_id"]: payment for payment in payments}

    settlement_counts = Counter(
        settlement["payment_id"]
        for settlement in settlements
        if settlement["settlement_status"] == "SETTLED"
    )

    matched = 0

    for settlement in settlements:
        settlement_id = settlement["settlement_id"]
        payment_id = settlement["payment_id"]
        payment = payment_index.get(payment_id)

        errors = []

        if payment is None:
            errors.append("PAYMENT_NOT_FOUND")

        elif payment_counts[payment_id] > 1:
            errors.append("AMBIGUOUS_PAYMENT_REFERENCE")

        else:
            if (
                settlement["settlement_status"] == "SETTLED"
                and payment["payment_status"] != "APPROVED"
            ):
                errors.append("PAYMENT_NOT_APPROVED")

            if settlement["gross_amount_pence"] != payment["amount_pence"]:
                errors.append("GROSS_AMOUNT_MISMATCH")

            if settlement["currency"] != payment["currency"]:
                errors.append("CURRENCY_MISMATCH")

        gross = settlement["gross_amount_pence"]
        fee = settlement["fee_pence"]
        net = settlement["net_amount_pence"]

        if fee < 0 or fee > gross:
            errors.append("INVALID_SETTLEMENT_FEE")

        if gross - fee != net:
            errors.append("NET_AMOUNT_MISMATCH")

        if settlement_counts[payment_id] > 1:
            errors.append("DUPLICATE_SETTLEMENT")

        if errors:
            issues.append(
                {
                    "settlement_id": settlement_id,
                    "payment_id": payment_id,
                    "errors": errors,
                }
            )

        else:
            matched += 1

    return {
        "status": "PASS" if not issues else "FAIL",
        "total_settlements": len(settlements),
        "matched_records": matched,
        "unmatched_records": len(issues),
        "issues": issues,
    }
