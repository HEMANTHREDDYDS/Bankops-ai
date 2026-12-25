"""Tests for reproducible banking generation."""

from datetime import timedelta

import pytest

from data_generator.context import GenerationContext


def test_default_seed():
    context = GenerationContext()

    assert context.seed == 42


def test_identifier_generation():
    assert GenerationContext.make_id("CUS", 1) == "CUS00000001"


def test_invalid_identifier_sequence():
    with pytest.raises(ValueError):
        GenerationContext.make_id("CUS", 0)


def test_money_is_integer():
    context = GenerationContext()

    assert type(context.random_money(5000)) is int


def test_money_boundaries():
    context = GenerationContext()

    values = [
        context.random_money(
            5000,
            minimum=100,
            maximum=10000,
        )
        for _ in range(100)
    ]

    assert all(100 <= value <= 10000 for value in values)


def test_invalid_money_median():
    context = GenerationContext()

    with pytest.raises(ValueError):
        context.random_money(0)


def test_invalid_money_boundaries():
    context = GenerationContext()

    with pytest.raises(ValueError):
        context.random_money(
            5000,
            minimum=1000,
            maximum=100,
        )


def test_invalid_sigma():
    context = GenerationContext()

    with pytest.raises(ValueError):
        context.random_money(5000, sigma=-1)


def test_reproducible_money():
    first = GenerationContext()
    second = GenerationContext()

    assert [first.random_money(5000) for _ in range(100)] == [
        second.random_money(5000) for _ in range(100)
    ]


def test_reproducible_faker():
    first = GenerationContext()
    second = GenerationContext()

    assert [first.faker.name() for _ in range(10)] == [
        second.faker.name() for _ in range(10)
    ]


def test_reproducible_weighted_sampling():
    first = GenerationContext()
    second = GenerationContext()

    assert [first.weighted_choice("customer_risk") for _ in range(100)] == [
        second.weighted_choice("customer_risk") for _ in range(100)
    ]


def test_valid_weighted_categories():
    context = GenerationContext()

    values = {context.weighted_choice("customer_risk") for _ in range(100)}

    assert values <= {"LOW", "MEDIUM", "HIGH"}


def test_timestamp_boundaries():
    context = GenerationContext()

    for _ in range(100):
        timestamp = context.random_timestamp()

        assert context.history_start <= timestamp <= context.reference_timestamp


def test_timestamp_timezone():
    context = GenerationContext()

    timestamp = context.random_timestamp()

    assert timestamp.utcoffset() == timedelta(0)


def test_invalid_timestamp_range():
    context = GenerationContext()

    with pytest.raises(ValueError):
        context.random_timestamp(
            start=context.reference_timestamp,
            end=context.history_start,
        )


def test_reproducible_timestamps():
    first = GenerationContext()
    second = GenerationContext()

    assert [first.random_timestamp() for _ in range(100)] == [
        second.random_timestamp() for _ in range(100)
    ]


def test_independent_random_contexts():
    first = GenerationContext()
    second = GenerationContext()
    third = GenerationContext()

    first.random_money(5000)
    first.random_money(5000)

    assert second.random_money(5000) == third.random_money(5000)
