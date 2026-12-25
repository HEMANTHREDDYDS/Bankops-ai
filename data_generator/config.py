"""Configuration management for synthetic banking data."""

from datetime import datetime, timedelta
from math import isclose, isfinite
from typing import Any

from configs.loader import (
    CONFIG_DIR,
    ConfigurationError,
    load_yaml,
)

BASE_ENTITIES = {
    "branches",
    "customers",
    "accounts",
    "transactions",
    "card_payments",
    "loans",
}

REQUIRED_DISTRIBUTIONS = {
    "customer_segment",
    "customer_risk",
    "customer_status",
    "inactive_customer_kyc",
    "account_type",
    "account_status",
    "transaction_type",
    "transaction_status",
    "transaction_channel",
    "payment_status",
    "loan_type",
}


def validate_generator_config(
    config: dict[str, Any],
) -> None:
    """Validate generator configuration."""

    generation = config["generation"]
    profiles = config["profiles"]

    if generation["synthetic_only"] is not True:
        raise ConfigurationError("Only synthetic data generation is permitted")

    seed = generation["seed"]

    if type(seed) is not int or not 0 <= seed < 2**32:
        raise ConfigurationError("Invalid random seed")

    if generation["currency"] != "GBP":
        raise ConfigurationError("Only GBP is supported")

    if generation["timezone"] != "UTC":
        raise ConfigurationError("Only UTC is supported")

    profile = generation["profile"]

    if profile not in profiles:
        raise ConfigurationError(f"Unknown generation profile: {profile}")

    history_days = generation["history_days"]

    if type(history_days) is not int or history_days <= 0:
        raise ConfigurationError("Invalid history days")

    try:
        reference = datetime.fromisoformat(generation["reference_timestamp"])
    except (ValueError, TypeError) as error:
        raise ConfigurationError("Invalid reference timestamp") from error

    if reference.utcoffset() != timedelta(0):
        raise ConfigurationError("Reference timestamp must use UTC")

    for name, counts in profiles.items():
        if set(counts) != BASE_ENTITIES:
            raise ConfigurationError(f"Invalid entities in profile: {name}")

        for entity, count in counts.items():
            if type(count) is not int or count <= 0:
                raise ConfigurationError(f"Invalid count: {name}.{entity}")

    distributions = config["distributions"]

    if not REQUIRED_DISTRIBUTIONS <= distributions.keys():
        raise ConfigurationError("Missing required distributions")

    for name, distribution in distributions.items():
        if not isinstance(distribution, dict) or not distribution:
            raise ConfigurationError(f"Empty distribution: {name}")

        for probability in distribution.values():
            if (
                type(probability) not in (int, float)
                or not isfinite(probability)
                or not 0 <= probability <= 1
            ):
                raise ConfigurationError(f"Invalid probability: {name}")

        if not isclose(
            sum(distribution.values()),
            1.0,
            abs_tol=1e-9,
            rel_tol=0,
        ):
            raise ConfigurationError(f"Distribution must sum to 1: {name}")


def load_generator_config(
    profile: str | None = None,
) -> dict[str, Any]:
    """Load generator settings with an optional profile."""

    config = load_yaml(CONFIG_DIR / "generator.yaml")

    if profile is not None:
        config["generation"]["profile"] = profile

    validate_generator_config(config)

    return config


def get_record_counts(
    config: dict[str, Any],
) -> dict[str, int]:
    """Return record targets for the active profile."""

    profile = config["generation"]["profile"]

    return dict(config["profiles"][profile])


def main() -> None:
    """Display validated generation configuration."""

    config = load_generator_config()
    counts = get_record_counts(config)

    print("=" * 60)
    print("BANKOPS AI - GENERATOR CONFIGURATION")
    print("=" * 60)

    print("Profile:", config["generation"]["profile"])
    print("Seed:", config["generation"]["seed"])

    print("\nDATASET TARGETS")

    for entity, count in counts.items():
        print(f"[PASS] {entity}: {count:,}")

    print(f"\nTotal base records: {sum(counts.values()):,}")

    print("\nDISTRIBUTIONS")

    for name, distribution in config["distributions"].items():
        print(f"[PASS] {name}: {sum(distribution.values()):.2f}")

    print("\n[PASS] Generator configuration validated")


if __name__ == "__main__":
    main()
