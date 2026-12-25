"""Generate synthetic merchant settlement records."""

from datetime import timedelta
from math import isclose, isfinite

from data_generator.context import GenerationContext
from data_generator.finance.settlement import (
    calculate_settlement_amounts,
)
from models.banking import CardPayment, Settlement


def validate_settlement_settings(settings: dict) -> None:
    """Validate settlement configuration."""

    if settings["eligible_payment_status"] != "APPROVED":
        raise ValueError("Only approved payments are eligible")

    probability = settings["settlement_probability"]

    if (
        type(probability) not in (int, float)
        or not isfinite(probability)
        or not 0 <= probability <= 1
    ):
        raise ValueError("Invalid settlement probability")

    calculate_settlement_amounts(
        10000,
        settings["fee_basis_points"],
    )

    minimum = settings["minimum_delay_hours"]
    maximum = settings["maximum_delay_hours"]

    if (
        type(minimum) is not int
        or type(maximum) is not int
        or not 0 <= minimum <= maximum <= 720
    ):
        raise ValueError("Invalid settlement delay")

    distribution = settings["status_distribution"]

    if set(distribution) != {"SETTLED", "PENDING", "FAILED"}:
        raise ValueError("Invalid settlement statuses")

    if any(
        type(weight) not in (int, float) or not isfinite(weight) or not 0 <= weight <= 1
        for weight in distribution.values()
    ):
        raise ValueError("Invalid settlement status probability")

    if not isclose(
        sum(distribution.values()),
        1.0,
        abs_tol=1e-9,
        rel_tol=0,
    ):
        raise ValueError("Settlement probabilities must sum to 1")


def generate_settlements(
    context: GenerationContext,
    payments: list[CardPayment],
) -> list[Settlement]:
    """Generate settlements for eligible card payments."""

    settings = context.config["settlements"]

    validate_settlement_settings(settings)

    if len({payment.payment_id for payment in payments}) != len(payments):
        raise ValueError("Duplicate payment identifiers")

    distribution = settings["status_distribution"]

    settlements = []

    for payment in payments:
        if payment.payment_status != "APPROVED":
            continue

        if context.random.random() >= settings["settlement_probability"]:
            continue

        delay_seconds = context.random.randint(
            settings["minimum_delay_hours"] * 3600,
            settings["maximum_delay_hours"] * 3600,
        )

        settlement_timestamp = payment.payment_timestamp + timedelta(
            seconds=delay_seconds
        )

        if settlement_timestamp > context.reference_timestamp:
            continue

        status = context.random.choices(
            list(distribution),
            weights=list(distribution.values()),
            k=1,
        )[0]

        fee, net = calculate_settlement_amounts(
            payment.amount_pence,
            settings["fee_basis_points"],
        )

        settlement = Settlement(
            settlement_id=context.make_id(
                "STL",
                len(settlements) + 1,
            ),
            payment_id=payment.payment_id,
            gross_amount_pence=payment.amount_pence,
            fee_pence=fee,
            net_amount_pence=net,
            currency=payment.currency,
            settlement_status=status,
            settlement_timestamp=settlement_timestamp,
        )

        settlements.append(settlement)

    return settlements
