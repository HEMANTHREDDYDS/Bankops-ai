"""Validate recovery safety controls."""

import pytest

from runbooks.recovery_policy import load_runbooks, plan_recovery

TARGET = "bankops.incidents.recovery_test"


def test_runbook_registry():
    assert len(load_runbooks()) == 10


@pytest.mark.parametrize(
    "incident",
    [
        "DUPLICATE_TRANSACTION",
        "MISSING_REQUIRED_AMOUNT",
        "ORPHAN_ACCOUNT",
        "SOURCE_VOLUME_MISMATCH",
        "FINANCIAL_RECONCILIATION_FAILURE",
    ],
)
def test_safe_default(incident):
    assert plan_recovery(incident, TARGET)["decision"] == "DRY_RUN"


@pytest.mark.parametrize(
    "target",
    [
        "bankops.bronze.transactions",
        "bankops.silver.transactions",
        "bankops.gold.banking_overview",
        "bankops.incidents.other_table",
        "bankops.incidents.recovery_test; DROP TABLE test",
    ],
)
def test_unsafe_targets(target):
    assert (
        plan_recovery("DUPLICATE_TRANSACTION", target, apply=True)["reason"]
        == "UNSAFE_TARGET"
    )


@pytest.mark.parametrize(
    "incident",
    [
        "MISSING_REQUIRED_AMOUNT",
        "ORPHAN_ACCOUNT",
        "FINANCIAL_RECONCILIATION_FAILURE",
    ],
)
def test_high_risk_approval_required(incident):
    assert plan_recovery(incident, TARGET, apply=True)["reason"] == "APPROVAL_REQUIRED"


def test_approved_simulation():
    assert (
        plan_recovery(
            "FINANCIAL_RECONCILIATION_FAILURE",
            TARGET,
            apply=True,
            approved=True,
        )["decision"]
        == "AUTHORIZED_SIMULATION"
    )


def test_low_risk_simulation():
    assert (
        plan_recovery("DUPLICATE_TRANSACTION", TARGET, apply=True)["decision"]
        == "AUTHORIZED_SIMULATION"
    )


def test_operational_incident_requires_manual_review():
    assert (
        plan_recovery(
            "SETTLEMENT_FAILED",
            TARGET,
            origin="SYNTHETIC_SLA",
            apply=True,
            approved=True,
        )["decision"]
        == "RECOMMEND_ONLY"
    )


def test_unknown_incident():
    assert plan_recovery("UNKNOWN", TARGET, apply=True)["reason"] == "UNKNOWN_INCIDENT"


def test_invalid_approval_flag():
    assert (
        plan_recovery(
            "FINANCIAL_RECONCILIATION_FAILURE",
            TARGET,
            apply=True,
            approved="yes",
        )["reason"]
        == "INVALID_CONTROL_FLAGS"
    )


def test_non_controlled_source_blocked():
    assert (
        plan_recovery(
            "DUPLICATE_TRANSACTION",
            TARGET,
            origin="QUALITY_MONITOR",
            apply=True,
        )["decision"]
        == "RECOMMEND_ONLY"
    )
