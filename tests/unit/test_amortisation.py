"""Tests for fixed-rate loan amortisation."""

import pytest

from data_generator.finance.amortisation import (
    monthly_payment_pence,
    outstanding_balance_pence,
)


def test_zero_interest_monthly_payment():
    assert monthly_payment_pence(120000, 0, 12) == 10000


def test_zero_interest_outstanding_balance():
    assert outstanding_balance_pence(120000, 0, 12, 6) == 60000


def test_known_monthly_payment():
    assert monthly_payment_pence(1000000, 600, 12) == 86066


def test_initial_balance():
    assert outstanding_balance_pence(1000000, 750, 60, 0) == 1000000


def test_matured_loan_balance():
    assert outstanding_balance_pence(1000000, 750, 60, 60) == 0


def test_balance_after_maturity():
    assert outstanding_balance_pence(1000000, 750, 60, 72) == 0


def test_balance_decreases_over_time():
    balances = [
        outstanding_balance_pence(1000000, 750, 60, month) for month in range(61)
    ]

    assert balances == sorted(
        balances,
        reverse=True,
    )


def test_positive_interest_increases_payment():
    assert monthly_payment_pence(1000000, 750, 60) > monthly_payment_pence(
        1000000, 0, 60
    )


def test_interest_payment_integer():
    assert type(monthly_payment_pence(1000000, 750, 60)) is int


def test_outstanding_balance_integer():
    assert type(outstanding_balance_pence(1000000, 750, 60, 12)) is int


@pytest.mark.parametrize(
    "principal",
    [0, -1, True],
)
def test_invalid_principal(principal):
    with pytest.raises(ValueError):
        monthly_payment_pence(principal, 750, 60)


@pytest.mark.parametrize(
    "rate",
    [-1, 10001, True],
)
def test_invalid_interest_rate(rate):
    with pytest.raises(ValueError):
        monthly_payment_pence(1000000, rate, 60)


@pytest.mark.parametrize(
    "term",
    [0, -1, 481, True],
)
def test_invalid_term(term):
    with pytest.raises(ValueError):
        monthly_payment_pence(1000000, 750, term)


@pytest.mark.parametrize(
    "elapsed",
    [-1, True],
)
def test_invalid_elapsed_months(elapsed):
    with pytest.raises(ValueError):
        outstanding_balance_pence(1000000, 750, 60, elapsed)
