"""Generate synthetic card payment authorisation events."""

from datetime import timedelta
from math import isclose, isfinite

from data_generator.config import get_record_counts
from data_generator.context import GenerationContext
from models.banking import Account, CardPayment
from validation.business_rules import validate_card_payment


def validate_payment_settings(settings: dict) -> None:
    """Validate card payment generation parameters."""

    categories = settings["merchant_categories"]

    if not categories:
        raise ValueError("Merchant categories are required")

    merchant_count = settings["merchant_count"]

    if type(merchant_count) is not int or merchant_count < len(categories):
        raise ValueError("Invalid merchant count")

    probability = settings["restricted_account_attempt_probability"]

    if (
        type(probability) not in (int, float)
        or not isfinite(probability)
        or not 0 <= probability <= 1
    ):
        raise ValueError("Invalid restricted account probability")

    probabilities = []

    for parameters in categories.values():
        weight = parameters["probability"]
        median = parameters["median_pence"]
        maximum = parameters["maximum_pence"]
        sigma = parameters["sigma"]

        if (
            type(weight) not in (int, float)
            or not isfinite(weight)
            or not 0 <= weight <= 1
        ):
            raise ValueError("Invalid merchant probability")

        if (
            type(median) is not int
            or type(maximum) is not int
            or not 1 <= median <= maximum <= 2**63 - 1
            or type(sigma) not in (int, float)
            or not isfinite(sigma)
            or sigma < 0
        ):
            raise ValueError("Invalid merchant amount settings")

        probabilities.append(weight)

    if not isclose(
        sum(probabilities),
        1.0,
        abs_tol=1e-9,
        rel_tol=0,
    ):
        raise ValueError("Merchant probabilities must sum to 1")

    delay = settings["ingestion_delay"]

    minimum = delay["minimum_seconds"]
    maximum = delay["maximum_seconds"]

    if (
        type(minimum) is not int
        or type(maximum) is not int
        or not 0 <= minimum <= maximum
    ):
        raise ValueError("Invalid payment ingestion delay")


def generate_merchant_registry(
    context: GenerationContext,
) -> dict[str, str]:
    """Create stable merchant-to-category mappings."""

    settings = context.config["card_payment_generation"]

    validate_payment_settings(settings)

    categories = list(settings["merchant_categories"])

    return {
        context.make_id("MER", index): categories[(index - 1) % len(categories)]
        for index in range(
            1,
            settings["merchant_count"] + 1,
        )
    }


def generate_card_payments(
    context: GenerationContext,
    accounts: list[Account],
    count: int | None = None,
) -> list[CardPayment]:
    """Generate validated card payment events."""

    if count is None:
        count = get_record_counts(context.config)["card_payments"]

    if type(count) is not int or count <= 0:
        raise ValueError("Payment count must be a positive integer")

    if not accounts:
        raise ValueError("Accounts are required")

    if len({account.account_id for account in accounts}) != len(accounts):
        raise ValueError("Duplicate account identifiers")

    settings = context.config["card_payment_generation"]

    validate_payment_settings(settings)

    active_accounts = [
        account
        for account in accounts
        if account.status == "ACTIVE" and account.opened_at <= context.history_start
    ]

    restricted_accounts = [
        account
        for account in accounts
        if account.status != "ACTIVE" and account.opened_at <= context.history_start
    ]

    if not active_accounts:
        raise ValueError("Active accounts are required")

    registry = generate_merchant_registry(context)

    merchants_by_category: dict[str, list[str]] = {}

    for merchant_id, category in registry.items():
        merchants_by_category.setdefault(category, []).append(merchant_id)

    categories = settings["merchant_categories"]

    category_names = list(categories)

    weights = [categories[name]["probability"] for name in category_names]

    delay = settings["ingestion_delay"]

    latest_event = context.reference_timestamp - timedelta(
        seconds=delay["maximum_seconds"]
    )

    timestamps = sorted(
        context.random_timestamp(end=latest_event) for _ in range(count)
    )

    payments = []

    for index, timestamp in enumerate(timestamps, start=1):
        account = context.random.choice(active_accounts)

        if (
            restricted_accounts
            and context.random.random()
            < settings["restricted_account_attempt_probability"]
        ):
            account = context.random.choice(restricted_accounts)

        category = context.random.choices(
            category_names,
            weights=weights,
            k=1,
        )[0]

        merchant_id = context.random.choice(merchants_by_category[category])

        parameters = categories[category]

        amount = context.random_money(
            median_pence=parameters["median_pence"],
            sigma=parameters["sigma"],
            maximum=parameters["maximum_pence"],
        )

        status = context.weighted_choice("payment_status")

        if account.status != "ACTIVE":
            status = "DECLINED"

        ingestion_timestamp = timestamp + timedelta(
            seconds=context.random.randint(
                delay["minimum_seconds"],
                delay["maximum_seconds"],
            )
        )

        payment = CardPayment(
            payment_id=context.make_id("PAY", index),
            account_id=account.account_id,
            merchant_id=merchant_id,
            merchant_category=category,
            amount_pence=amount,
            currency=context.currency,
            payment_status=status,
            payment_timestamp=timestamp,
            ingestion_timestamp=ingestion_timestamp,
        )

        issues = validate_card_payment(payment)

        if issues:
            raise ValueError(
                f"Invalid generated payment {payment.payment_id}: {issues}"
            )

        payments.append(payment)

    return payments
