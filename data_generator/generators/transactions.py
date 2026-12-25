"""Generate chronological synthetic banking transactions."""

from datetime import timedelta
from math import isfinite

from data_generator.config import get_record_counts
from data_generator.context import GenerationContext
from models.banking import Account, Transaction
from validation.business_rules import validate_transaction


def validate_transaction_settings(settings: dict) -> None:
    """Validate transaction-specific generation parameters."""

    probabilities = (
        "restricted_account_attempt_probability",
        "transfer_credit_probability",
    )

    for name in probabilities:
        value = settings[name]

        if (
            type(value) not in (int, float)
            or not isfinite(value)
            or not 0 <= value <= 1
        ):
            raise ValueError(f"Invalid probability: {name}")

    delay = settings["ingestion_delay"]

    minimum = delay["minimum_seconds"]
    maximum = delay["maximum_seconds"]

    if (
        type(minimum) is not int
        or type(maximum) is not int
        or not 0 <= minimum <= maximum
    ):
        raise ValueError("Invalid ingestion delay")

    activity = settings["activity"]

    if (
        not isfinite(activity["sigma"])
        or activity["sigma"] < 0
        or not isfinite(activity["minimum_weight"])
        or activity["minimum_weight"] <= 0
    ):
        raise ValueError("Invalid activity settings")

    required_types = {
        "DEPOSIT",
        "WITHDRAWAL",
        "TRANSFER",
        "PAYMENT",
        "REFUND",
    }

    if set(settings["amounts"]) != required_types:
        raise ValueError("Invalid transaction amount types")

    for parameters in settings["amounts"].values():
        median = parameters["median_pence"]
        maximum = parameters["maximum_pence"]
        sigma = parameters["sigma"]

        if (
            type(median) is not int
            or type(maximum) is not int
            or not 1 <= median <= maximum <= 2**63 - 1
            or not isfinite(sigma)
            or sigma < 0
        ):
            raise ValueError("Invalid monetary settings")


def select_direction(
    context: GenerationContext,
    transaction_type: str,
) -> str:
    """Determine the financial direction of a transaction."""

    if transaction_type in {"DEPOSIT", "REFUND"}:
        return "CREDIT"

    if transaction_type in {"WITHDRAWAL", "PAYMENT"}:
        return "DEBIT"

    if transaction_type == "TRANSFER":
        probability = context.config["transaction_generation"][
            "transfer_credit_probability"
        ]

        return "CREDIT" if context.random.random() < probability else "DEBIT"

    raise ValueError(f"Unknown transaction type: {transaction_type}")


def generate_transactions(
    context: GenerationContext,
    accounts: list[Account],
    count: int | None = None,
) -> list[Transaction]:
    """Generate transactions with simulated balance controls."""

    if count is None:
        count = get_record_counts(context.config)["transactions"]

    if type(count) is not int or count <= 0:
        raise ValueError("Transaction count must be a positive integer")

    if not accounts:
        raise ValueError("Accounts are required")

    if len({account.account_id for account in accounts}) != len(accounts):
        raise ValueError("Duplicate account identifiers")

    settings = context.config["transaction_generation"]

    validate_transaction_settings(settings)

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

    balances = {
        account.account_id: account.opening_balance_pence for account in accounts
    }

    activity = settings["activity"]

    weights = [
        max(
            activity["minimum_weight"],
            float(
                context.numpy.lognormal(
                    mean=0,
                    sigma=activity["sigma"],
                )
            ),
        )
        for _ in active_accounts
    ]

    delay = settings["ingestion_delay"]

    latest_event = context.reference_timestamp - timedelta(
        seconds=delay["maximum_seconds"]
    )

    timestamps = sorted(
        context.random_timestamp(end=latest_event) for _ in range(count)
    )

    selected_accounts = context.random.choices(
        active_accounts,
        weights=weights,
        k=count,
    )

    transactions = []

    for index, timestamp in enumerate(timestamps, start=1):
        account = selected_accounts[index - 1]

        if (
            restricted_accounts
            and context.random.random()
            < settings["restricted_account_attempt_probability"]
        ):
            account = context.random.choice(restricted_accounts)

        transaction_type = context.weighted_choice("transaction_type")

        direction = select_direction(
            context,
            transaction_type,
        )

        parameters = settings["amounts"][transaction_type]

        amount = context.random_money(
            median_pence=parameters["median_pence"],
            sigma=parameters["sigma"],
            maximum=parameters["maximum_pence"],
        )

        status = context.weighted_choice("transaction_status")

        if account.status != "ACTIVE":
            status = "FAILED"

        current_balance = balances[account.account_id]

        if status == "SUCCESS" and direction == "DEBIT" and amount > current_balance:
            status = "FAILED"

        if (
            status == "SUCCESS"
            and direction == "CREDIT"
            and current_balance + amount > 2**63 - 1
        ):
            status = "FAILED"

        ingestion_timestamp = timestamp + timedelta(
            seconds=context.random.randint(
                delay["minimum_seconds"],
                delay["maximum_seconds"],
            )
        )

        transaction = Transaction(
            transaction_id=context.make_id("TXN", index),
            account_id=account.account_id,
            transaction_type=transaction_type,
            direction=direction,
            amount_pence=amount,
            currency=context.currency,
            status=status,
            channel=context.weighted_choice("transaction_channel"),
            transaction_timestamp=timestamp,
            ingestion_timestamp=ingestion_timestamp,
        )

        issues = validate_transaction(transaction)

        if issues:
            raise ValueError(
                f"Invalid generated transaction {transaction.transaction_id}: {issues}"
            )

        if status == "SUCCESS":
            if direction == "CREDIT":
                balances[account.account_id] += amount
            else:
                balances[account.account_id] -= amount

        transactions.append(transaction)

    return transactions
