"""NovaBank banking entity models."""

from datetime import date
from typing import Annotated, Literal

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    model_validator,
)

Identifier = Annotated[
    str,
    Field(min_length=1, max_length=100),
]

PositiveMoney = Annotated[
    int,
    Field(strict=True, gt=0, le=2**63 - 1),
]

NonNegativeMoney = Annotated[
    int,
    Field(strict=True, ge=0, le=2**63 - 1),
]

Currency = Literal["GBP"]


class BankingModel(BaseModel):
    """Common validation settings."""

    model_config = ConfigDict(
        extra="forbid",
        str_strip_whitespace=True,
        validate_assignment=True,
    )


class Branch(BankingModel):
    """Banking branch reference data."""

    branch_id: Identifier
    branch_name: str
    city: str
    country: str
    status: Literal["ACTIVE", "INACTIVE"]
    created_at: AwareDatetime


class Customer(BankingModel):
    """Synthetic customer profile."""

    customer_id: Identifier
    first_name: str
    last_name: str
    email: str
    date_of_birth: date

    customer_segment: Literal["RETAIL", "PREMIUM", "BUSINESS"]

    risk_rating: Literal["LOW", "MEDIUM", "HIGH"]

    kyc_status: Literal["VERIFIED", "PENDING", "REJECTED"]

    status: Literal["ACTIVE", "INACTIVE", "SUSPENDED"]

    created_at: AwareDatetime
    updated_at: AwareDatetime


class Account(BankingModel):
    """Customer banking account."""

    account_id: Identifier
    customer_id: Identifier
    branch_id: Identifier

    account_type: Literal["CURRENT", "SAVINGS", "BUSINESS"]

    currency: Currency
    opening_balance_pence: NonNegativeMoney

    status: Literal["ACTIVE", "FROZEN", "CLOSED"]

    opened_at: AwareDatetime
    updated_at: AwareDatetime


class Transaction(BankingModel):
    """Core banking financial transaction."""

    transaction_id: Identifier
    account_id: Identifier

    transaction_type: Literal[
        "DEPOSIT",
        "WITHDRAWAL",
        "TRANSFER",
        "PAYMENT",
        "REFUND",
    ]

    direction: Literal["CREDIT", "DEBIT"]

    amount_pence: PositiveMoney
    currency: Currency

    status: Literal["SUCCESS", "FAILED", "PENDING"]

    channel: Literal["MOBILE", "WEB", "ATM", "BRANCH", "API"]

    transaction_timestamp: AwareDatetime
    ingestion_timestamp: AwareDatetime

    @model_validator(mode="after")
    def validate_direction(self):
        """Validate transaction direction."""

        credit_types = {"DEPOSIT", "REFUND"}
        debit_types = {"WITHDRAWAL", "PAYMENT"}

        if self.transaction_type in credit_types and self.direction != "CREDIT":
            raise ValueError("Transaction requires CREDIT direction")

        if self.transaction_type in debit_types and self.direction != "DEBIT":
            raise ValueError("Transaction requires DEBIT direction")

        return self


class CardPayment(BankingModel):
    """Card payment gateway event."""

    payment_id: Identifier
    account_id: Identifier
    merchant_id: Identifier
    merchant_category: str

    amount_pence: PositiveMoney
    currency: Currency

    payment_status: Literal[
        "APPROVED",
        "DECLINED",
        "PENDING",
        "REVERSED",
    ]

    payment_timestamp: AwareDatetime
    ingestion_timestamp: AwareDatetime


class Loan(BankingModel):
    """Customer loan agreement."""

    loan_id: Identifier
    customer_id: Identifier

    loan_type: Literal["PERSONAL", "MORTGAGE", "BUSINESS", "AUTO"]

    principal_pence: PositiveMoney

    interest_rate_bps: Annotated[
        int,
        Field(strict=True, ge=0, le=10000),
    ]

    term_months: Annotated[
        int,
        Field(strict=True, gt=0, le=480),
    ]

    outstanding_balance_pence: NonNegativeMoney

    status: Literal["ACTIVE", "CLOSED", "DEFAULTED"]

    issued_at: AwareDatetime
    updated_at: AwareDatetime


class Settlement(BankingModel):
    """Financial settlement record."""

    settlement_id: Identifier
    payment_id: Identifier

    gross_amount_pence: PositiveMoney
    fee_pence: NonNegativeMoney
    net_amount_pence: NonNegativeMoney

    currency: Currency

    settlement_status: Literal["SETTLED", "PENDING", "FAILED"]

    settlement_timestamp: AwareDatetime

    @model_validator(mode="after")
    def validate_amounts(self):
        """Validate settlement reconciliation."""

        if self.fee_pence > self.gross_amount_pence:
            raise ValueError("Fee cannot exceed gross amount")

        expected_net = self.gross_amount_pence - self.fee_pence

        if self.net_amount_pence != expected_net:
            raise ValueError("Settlement net amount mismatch")

        return self


class CustomerChange(BankingModel):
    """Customer change data capture event."""

    event_id: Identifier
    customer_id: Identifier

    operation: Literal["INSERT", "UPDATE", "DELETE"]

    event_sequence: Annotated[
        int,
        Field(strict=True, gt=0, le=2**63 - 1),
    ]

    before: Customer | None
    after: Customer | None

    event_timestamp: AwareDatetime
    ingestion_timestamp: AwareDatetime

    @model_validator(mode="after")
    def validate_operation(self):
        """Validate CDC operation payloads."""

        if self.operation == "INSERT" and (
            self.before is not None or self.after is None
        ):
            raise ValueError("Invalid INSERT payload")

        if self.operation == "UPDATE" and (self.before is None or self.after is None):
            raise ValueError("Invalid UPDATE payload")

        if self.operation == "DELETE" and (
            self.before is None or self.after is not None
        ):
            raise ValueError("Invalid DELETE payload")

        for record in (self.before, self.after):
            if record is not None and record.customer_id != self.customer_id:
                raise ValueError("CDC customer ID mismatch")

        return self


MODEL_REGISTRY = {
    "branches": Branch,
    "customers": Customer,
    "accounts": Account,
    "transactions": Transaction,
    "card_payments": CardPayment,
    "loans": Loan,
    "settlements": Settlement,
    "customer_changes": CustomerChange,
}
