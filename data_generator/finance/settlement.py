"""Exact integer-pence settlement calculations."""


def calculate_settlement_amounts(
    gross_pence: int,
    fee_basis_points: int,
) -> tuple[int, int]:
    """Return processing fee and net settlement."""

    if type(gross_pence) is not int or not 0 < gross_pence <= 2**63 - 1:
        raise ValueError("Invalid gross payment amount")

    if type(fee_basis_points) is not int or not 0 <= fee_basis_points <= 10000:
        raise ValueError("Invalid settlement fee rate")

    fee_pence = (gross_pence * fee_basis_points + 5000) // 10000

    net_pence = gross_pence - fee_pence

    return fee_pence, net_pence
