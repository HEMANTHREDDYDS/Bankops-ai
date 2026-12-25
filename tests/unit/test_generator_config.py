"""Tests for synthetic data generation configuration."""

import pytest

from configs.loader import ConfigurationError
from data_generator.config import (
    get_record_counts,
    load_generator_config,
    validate_generator_config,
)


def test_default_profile():
    config = load_generator_config()

    assert config["generation"]["profile"] == "development"


def test_development_record_count():
    config = load_generator_config()

    assert sum(get_record_counts(config).values()) == 18520


@pytest.mark.parametrize(
    ("profile", "expected"),
    [
        ("integration", 185050),
        ("performance", 925100),
        ("scale", 1850200),
    ],
)
def test_generation_profiles(profile, expected):
    config = load_generator_config(profile)

    assert sum(get_record_counts(config).values()) == expected


def test_invalid_profile():
    with pytest.raises(ConfigurationError):
        load_generator_config("unknown")


def test_synthetic_only_policy():
    config = load_generator_config()

    config["generation"]["synthetic_only"] = False

    with pytest.raises(ConfigurationError):
        validate_generator_config(config)


def test_invalid_seed():
    config = load_generator_config()

    config["generation"]["seed"] = -1

    with pytest.raises(ConfigurationError):
        validate_generator_config(config)


def test_invalid_distribution():
    config = load_generator_config()

    config["distributions"]["customer_risk"]["LOW"] = 0.99

    with pytest.raises(ConfigurationError):
        validate_generator_config(config)


def test_negative_probability():
    config = load_generator_config()

    config["distributions"]["customer_risk"]["LOW"] = -0.1

    with pytest.raises(ConfigurationError):
        validate_generator_config(config)


def test_invalid_record_count():
    config = load_generator_config()

    config["profiles"]["development"]["customers"] = 0

    with pytest.raises(ConfigurationError):
        validate_generator_config(config)


def test_invalid_currency():
    config = load_generator_config()

    config["generation"]["currency"] = "USD"

    with pytest.raises(ConfigurationError):
        validate_generator_config(config)


def test_missing_timestamp_timezone():
    config = load_generator_config()

    config["generation"]["reference_timestamp"] = "2026-12-24T23:59:59"

    with pytest.raises(ConfigurationError):
        validate_generator_config(config)


def test_invalid_history_days():
    config = load_generator_config()

    config["generation"]["history_days"] = 0

    with pytest.raises(ConfigurationError):
        validate_generator_config(config)
