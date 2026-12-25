"""Test metadata-driven banking integrity checks."""

from copy import deepcopy

import pytest

from validation.referential_integrity import validate_integrity


@pytest.fixture
def datasets():
    """Create a small relational banking dataset."""
    return {
        "branches": [
            {"branch_id": "BR001"},
        ],
        "customers": [
            {"customer_id": "CUS001"},
        ],
        "accounts": [
            {
                "account_id": "ACC001",
                "customer_id": "CUS001",
                "branch_id": "BR001",
            },
        ],
        "transactions": [
            {
                "transaction_id": "TXN001",
                "account_id": "ACC001",
            },
        ],
        "card_payments": [
            {
                "payment_id": "PAY001",
                "account_id": "ACC001",
            },
        ],
        "loans": [
            {
                "loan_id": "LOAN001",
                "customer_id": "CUS001",
            },
        ],
        "settlements": [
            {
                "settlement_id": "SET001",
                "payment_id": "PAY001",
            },
        ],
        "customer_changes": [],
    }


def get_rules(report):
    """Extract detected rule violations."""
    return {issue["rule"] for issue in report["issues"]}


def test_valid_dataset(datasets):
    report = validate_integrity(datasets)
    assert report["status"] == "PASS"
    assert report["total_issues"] == 0


def test_duplicate_transaction(datasets):
    datasets["transactions"].append(deepcopy(datasets["transactions"][0]))

    report = validate_integrity(datasets)

    assert "DUPLICATE_PRIMARY_KEY" in get_rules(report)


def test_missing_primary_key(datasets):
    datasets["transactions"][0]["transaction_id"] = None

    report = validate_integrity(datasets)

    assert "MISSING_PRIMARY_KEY" in get_rules(report)


def test_orphan_transaction(datasets):
    datasets["transactions"][0]["account_id"] = "ACC999"

    report = validate_integrity(datasets)

    assert "ORPHAN_FOREIGN_KEY" in get_rules(report)


def test_orphan_account_customer(datasets):
    datasets["accounts"][0]["customer_id"] = "CUS999"

    report = validate_integrity(datasets)

    assert "ORPHAN_FOREIGN_KEY" in get_rules(report)


def test_orphan_account_branch(datasets):
    datasets["accounts"][0]["branch_id"] = "BR999"

    report = validate_integrity(datasets)

    assert "ORPHAN_FOREIGN_KEY" in get_rules(report)


def test_orphan_settlement(datasets):
    datasets["settlements"][0]["payment_id"] = "PAY999"

    report = validate_integrity(datasets)

    assert "ORPHAN_FOREIGN_KEY" in get_rules(report)


def test_missing_reference_dataset(datasets):
    del datasets["accounts"]

    report = validate_integrity(datasets)

    assert "MISSING_REFERENCE_DATASET" in get_rules(report)
