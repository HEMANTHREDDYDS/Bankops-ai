"""Validate Phase 16 medallion integration evidence."""

import json
from pathlib import Path

import pytest

EVIDENCE = Path(__file__).resolve().parents[2] / "docs" / "evidence"


def load_result(filename):
    return json.loads((EVIDENCE / filename).read_text(encoding="utf-8"))


def test_silver_publication():
    result = load_result("phase_16_silver_results.json")

    assert result["bronze_entities"] == result["silver_entities"] == 8
    assert result["bronze_records"] == result["silver_records"] == 23251
    assert sum(result["silver_record_counts"].values()) == 23251
    assert result["foreign_keys_validated"] == 6
    assert result["quality_gate"] == "PASS"

    for entity in result["quality_results"].values():
        assert entity["invalid_records"] == 0
        assert entity["duplicate_records"] == 0


def test_silver_quarantine_and_reconciliation():
    result = load_result("phase_16_silver_results.json")

    assert result["controlled_test_records"] == 104
    assert result["controlled_accepted_records"] == 100
    assert result["controlled_quarantined_records"] == 4
    assert result["financial_exceptions"] == 0
    assert result["financial_difference_pence"] == 0
    assert result["bronze_amount_pence"] == result["silver_amount_pence"]


def test_gold_publication():
    result = load_result("phase_16_gold_results.json")

    assert result["gold_tables"] == 6
    assert result["silver_records"] == 23251
    assert result["gold_record_counts"] == {
        "daily_transaction_kpis": 365,
        "account_balances": 2000,
        "branch_performance": 20,
        "loan_portfolio": 11,
        "settlement_kpis": 3,
        "banking_overview": 1,
    }
    assert result["gold_publication_validation"] == "PASS"


def test_gold_banking_financial_metrics():
    result = load_result("phase_16_gold_results.json")
    metrics = result["banking_metrics"]

    assert metrics["total_transactions"] == 10000
    assert metrics["successful_transactions"] == 9183
    assert metrics["success_rate_percent"] == 91.83

    assert (
        metrics["opening_balance_pence"]
        + metrics["successful_credits_pence"]
        - metrics["successful_debits_pence"]
        == metrics["closing_balance_pence"]
    )

    assert (
        metrics["settled_gross_pence"] - metrics["settlement_fees_pence"]
        == metrics["settled_net_pence"]
    )

    assert result["account_financial_difference_pence"] == 0
    assert result["settlement_financial_difference_pence"] == 0


@pytest.mark.parametrize(
    ("filename", "preservation_key"),
    [
        (
            "phase_16_silver_results.json",
            "original_bronze_versions_unchanged",
        ),
        (
            "phase_16_gold_results.json",
            "original_silver_versions_unchanged",
        ),
    ],
)
def test_upstream_preservation(filename, preservation_key):
    result = load_result(filename)

    assert result["status"] == "PASS"
    assert result[preservation_key]
