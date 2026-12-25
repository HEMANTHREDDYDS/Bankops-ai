"""Fixed-rate loan amortisation calculations."""

from decimal import ROUND_HALF_UP, Decimal, localcontext


def validate_loan_inputs(
    principal_pence: int,
    annual_rate_bps: int,
    term_months: int,
) -> None:
    """Validate financial calculation inputs."""

    if type(principal_pence) is not int or not 0 < principal_pence <= 2**63 - 1:
        raise ValueError("Invalid loan principal")

    if type(annual_rate_bps) is not int or not 0 <= annual_rate_bps <= 10000:
        raise ValueError("Invalid annual interest rate")

    if type(term_months) is not int or not 1 <= term_months <= 480:
        raise ValueError("Invalid loan term")


def monthly_payment_pence(
    principal_pence: int,
    annual_rate_bps: int,
    term_months: int,
) -> int:
    """Calculate the rounded monthly repayment."""

    validate_loan_inputs(
        principal_pence,
        annual_rate_bps,
        term_months,
    )

    with localcontext() as ctx:
        ctx.prec = 50

        principal = Decimal(principal_pence)

        rate = Decimal(annual_rate_bps) / Decimal(120000)

        if rate == 0:
            payment = principal / term_months
        else:
            factor = (1 + rate) ** term_months

            payment = principal * rate * factor / (factor - 1)

        return int(
            payment.quantize(
                Decimal(1),
                rounding=ROUND_HALF_UP,
            )
        )


def outstanding_balance_pence(
    principal_pence: int,
    annual_rate_bps: int,
    term_months: int,
    elapsed_months: int,
) -> int:
    """Calculate remaining principal after scheduled payments."""

    validate_loan_inputs(
        principal_pence,
        annual_rate_bps,
        term_months,
    )

    if type(elapsed_months) is not int or elapsed_months < 0:
        raise ValueError("Invalid elapsed months")

    if elapsed_months == 0:
        return principal_pence

    if elapsed_months >= term_months:
        return 0

    with localcontext() as ctx:
        ctx.prec = 50

        principal = Decimal(principal_pence)

        rate = Decimal(annual_rate_bps) / Decimal(120000)

        if rate == 0:
            balance = principal * (
                Decimal(term_months - elapsed_months) / Decimal(term_months)
            )

        else:
            total_factor = (1 + rate) ** term_months

            elapsed_factor = (1 + rate) ** elapsed_months

            balance = principal * ((total_factor - elapsed_factor) / (total_factor - 1))

        rounded = int(
            balance.quantize(
                Decimal(1),
                rounding=ROUND_HALF_UP,
            )
        )

        return max(
            0,
            min(principal_pence, rounded),
        )
