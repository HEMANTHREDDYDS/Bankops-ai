"""Domain-specific NovaBank business rules."""

from models.banking import (
    Account,
    CardPayment,
    Customer,
    Loan,
    Transaction,
)


def validate_customer(customer: Customer) -> list[str]:
    """Validate customer business rules."""
    errors = []

    if customer.updated_at < customer.created_at:
        errors.append("CUSTOMER_TIMESTAMP_ORDER")

    reference_date = customer.created_at.date()
    birth_date = customer.date_of_birth

    age = (
        reference_date.year
        - birth_date.year
        - (
            (reference_date.month, reference_date.day)
            < (birth_date.month, birth_date.day)
        )
    )

    if age < 18:
        errors.append("CUSTOMER_MINIMUM_AGE")

    if age > 120:
        errors.append("CUSTOMER_INVALID_AGE")

    if customer.status == "ACTIVE" and customer.kyc_status != "VERIFIED":
        errors.append("CUSTOMER_KYC_NOT_VERIFIED")

    return errors


def validate_account(account: Account) -> list[str]:
    """Validate account business rules."""
    errors = []

    if account.updated_at < account.opened_at:
        errors.append("ACCOUNT_TIMESTAMP_ORDER")

    return errors


def validate_transaction(
    transaction: Transaction,
) -> list[str]:
    """Validate transaction business rules."""
    errors = []

    if transaction.ingestion_timestamp < transaction.transaction_timestamp:
        errors.append("TRANSACTION_TIMESTAMP_ORDER")

    return errors


def validate_card_payment(
    payment: CardPayment,
) -> list[str]:
    """Validate card payment business rules."""
    errors = []

    if payment.ingestion_timestamp < payment.payment_timestamp:
        errors.append("PAYMENT_TIMESTAMP_ORDER")

    return errors


def validate_loan(loan: Loan) -> list[str]:
    """Validate loan business rules."""
    errors = []

    if loan.updated_at < loan.issued_at:
        errors.append("LOAN_TIMESTAMP_ORDER")

    if loan.status == "CLOSED" and loan.outstanding_balance_pence != 0:
        errors.append("CLOSED_LOAN_HAS_BALANCE")

    return errors
