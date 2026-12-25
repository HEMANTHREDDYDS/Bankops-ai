"""Generate relational synthetic banking accounts."""

from data_generator.config import get_record_counts
from data_generator.context import GenerationContext
from models.banking import Account, Branch, Customer
from validation.business_rules import validate_account


def select_account_type(
    context: GenerationContext,
    customer: Customer,
) -> str:
    """Select an account type permitted for the customer."""

    distribution = context.config["distributions"]["account_type"]

    eligible = {
        name: weight
        for name, weight in distribution.items()
        if name != "BUSINESS" or customer.customer_segment == "BUSINESS"
    }

    return context.random.choices(
        population=list(eligible),
        weights=list(eligible.values()),
        k=1,
    )[0]


def select_account_status(
    context: GenerationContext,
    customer: Customer,
) -> str:
    """Apply simplified customer-account status policies."""

    if customer.status == "INACTIVE":
        return "CLOSED"

    if customer.status == "SUSPENDED":
        return context.random.choices(
            ["FROZEN", "CLOSED"],
            weights=[0.8, 0.2],
            k=1,
        )[0]

    return context.weighted_choice("account_status")


def generate_accounts(
    context: GenerationContext,
    customers: list[Customer],
    branches: list[Branch],
    count: int | None = None,
) -> list[Account]:
    """Generate accounts with valid parent references."""

    if count is None:
        count = get_record_counts(context.config)["accounts"]

    if type(count) is not int or count <= 0:
        raise ValueError("Account count must be a positive integer")

    if not customers:
        raise ValueError("Customers are required")

    if len({customer.customer_id for customer in customers}) != len(customers):
        raise ValueError("Duplicate customer identifiers")

    if len({branch.branch_id for branch in branches}) != len(branches):
        raise ValueError("Duplicate branch identifiers")

    eligible_branches = [
        branch
        for branch in branches
        if branch.status == "ACTIVE" and branch.created_at <= context.history_start
    ]

    if not eligible_branches:
        raise ValueError("Active branches are required")

    if any(customer.created_at > context.history_start for customer in customers):
        raise ValueError("Customer created after history start")

    balance_config = context.config["account_generation"]["opening_balances"]

    accounts = []

    customer_pool = list(customers)

    context.random.shuffle(customer_pool)

    for index in range(1, count + 1):
        if index <= len(customer_pool):
            customer = customer_pool[index - 1]
        else:
            customer = context.random.choice(customer_pool)

        branch = context.random.choice(eligible_branches)

        account_type = select_account_type(
            context,
            customer,
        )

        status = select_account_status(
            context,
            customer,
        )

        earliest_opening = max(
            customer.created_at,
            branch.created_at,
        )

        opened_at = context.random_timestamp(
            start=earliest_opening,
            end=context.history_start,
        )

        updated_at = context.random_timestamp(
            start=opened_at,
            end=context.reference_timestamp,
        )

        parameters = balance_config[account_type]

        opening_balance = context.random_money(
            median_pence=parameters["median_pence"],
            sigma=parameters["sigma"],
            maximum=parameters["maximum_pence"],
        )

        account = Account(
            account_id=context.make_id("ACC", index),
            customer_id=customer.customer_id,
            branch_id=branch.branch_id,
            account_type=account_type,
            currency=context.currency,
            opening_balance_pence=opening_balance,
            status=status,
            opened_at=opened_at,
            updated_at=updated_at,
        )

        issues = validate_account(account)

        if issues:
            raise ValueError(
                f"Invalid generated account {account.account_id}: {issues}"
            )

        accounts.append(account)

    return accounts
