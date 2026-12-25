"""Tests for exact settlement financial calculations."""

import pytest

from data_generator.finance.settlement import (
    calculate_settlement_amounts,
)


@pytest.mark.parametrize(
    ("gross", "bps", "fee", "net"),
    [
        (10000, 150, 150, 9850),
        (10000, 0, 0, 10000),
        (10000, 10000, 10000, 0),
        (100, 150, 2, 98),
        (1, 150, 0, 1),
        (9999, 150, 150, 9849),
        (10000, 250, 250, 9750),
    ],
)
def test_settlement_calculations(gross, bps, fee, net):
    assert calculate_settlement_amounts(gross, bps) == (fee, net)


@pytest.mark.parametrize(
    "gross",
    [0, -1, True, 10.5, 2**63],
)
def test_invalid_gross(gross):
    with pytest.raises(ValueError):
        calculate_settlement_amounts(gross, 150)


@pytest.mark.parametrize(
    "bps",
    [-1, 10001, True, 1.5],
)
def test_invalid_fee_rate(bps):
    with pytest.raises(ValueError):
        calculate_settlement_amounts(10000, bps)


def test_large_integer_precision():
    gross = 2**63 - 1

    fee, net = calculate_settlement_amounts(gross, 150)

    assert fee + net == gross
    assert type(fee) is int
    assert type(net) is int
