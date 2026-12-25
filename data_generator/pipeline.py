"""Unified synthetic banking data generation pipeline."""

from time import perf_counter

from data_generator.config import load_generator_config
from data_generator.context import GenerationContext
from data_generator.generators.accounts import generate_accounts
from data_generator.generators.branches import generate_branches
from data_generator.generators.card_payments import (
    generate_card_payments,
)
from data_generator.generators.customer_changes import (
    generate_customer_changes,
)
from data_generator.generators.customers import generate_customers
from data_generator.generators.loans import generate_loans
from data_generator.generators.settlements import generate_settlements
from data_generator.generators.transactions import (
    generate_transactions,
)


def generate_dataset(
    profile: str | None = None,
) -> dict:
    """Generate all eight banking entities in dependency order."""

    started = perf_counter()

    config = load_generator_config(profile)
    context = GenerationContext(config)

    datasets = {}
    timings = {}

    def generate(name, generator, *args):
        entity_started = perf_counter()

        records = generator(context, *args)

        datasets[name] = records

        timings[name] = round(perf_counter() - entity_started, 6)

        return records

    branches = generate("branches", generate_branches)

    customers = generate("customers", generate_customers)

    accounts = generate(
        "accounts",
        generate_accounts,
        customers,
        branches,
    )

    generate(
        "transactions",
        generate_transactions,
        accounts,
    )

    payments = generate(
        "card_payments",
        generate_card_payments,
        accounts,
    )

    generate(
        "loans",
        generate_loans,
        customers,
    )

    generate(
        "settlements",
        generate_settlements,
        payments,
    )

    generate(
        "customer_changes",
        generate_customer_changes,
        customers,
    )

    counts = {name: len(records) for name, records in datasets.items()}

    return {
        "datasets": datasets,
        "config": config,
        "metadata": {
            "profile": config["generation"]["profile"],
            "seed": context.seed,
            "synthetic_only": True,
            "reference_timestamp": (context.reference_timestamp.isoformat()),
            "entity_counts": counts,
            "total_records": sum(counts.values()),
            "generation_seconds": round(perf_counter() - started, 6),
            "entity_generation_seconds": timings,
        },
    }
