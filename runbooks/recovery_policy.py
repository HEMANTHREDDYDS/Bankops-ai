"""Safety-gated recovery planning for synthetic banking incidents."""

import re
from pathlib import Path

from configs.loader import load_yaml

CONFIG = Path(__file__).resolve().parents[1] / "configs/recovery_runbooks.yaml"

POLICY = {
    "DUPLICATE_TRANSACTION": ("DEDUPLICATE_IDENTICAL", "LOW"),
    "MISSING_REQUIRED_AMOUNT": ("RESTORE_TRUSTED_RECORD", "HIGH"),
    "ORPHAN_ACCOUNT": ("RESTORE_TRUSTED_REFERENCE", "HIGH"),
    "SOURCE_VOLUME_MISMATCH": ("REPLAY_MISSING_RECORDS", "MEDIUM"),
    "FINANCIAL_RECONCILIATION_FAILURE": ("RECONCILE_TRUSTED_SOURCE", "HIGH"),
    "MISSING_SETTLEMENT": ("INVESTIGATE_SETTLEMENT", "MANUAL"),
    "SETTLEMENT_SLA_BREACH": ("INVESTIGATE_SETTLEMENT", "MANUAL"),
    "SETTLEMENT_FAILED": ("REVIEW_SETTLEMENT_RETRY", "MANUAL"),
    "STALE": ("INVESTIGATE_FRESHNESS", "MANUAL"),
    "FUTURE_EVENT": ("INVESTIGATE_TIMESTAMP", "MANUAL"),
}


def load_runbooks():
    config = load_yaml(CONFIG)

    if config.get("synthetic_only") is not True:
        raise ValueError("Synthetic-only execution is required")

    if config.get("dry_run_default") is not True:
        raise ValueError("Dry-run must be the default")

    definitions = config["runbooks"]

    if set(definitions) != set(POLICY):
        raise ValueError("Invalid runbook coverage")

    for incident, definition in definitions.items():
        configured = (definition["action"], definition["risk"])

        if configured != POLICY[incident]:
            raise ValueError(f"Unsafe runbook configuration: {incident}")

    return definitions


def plan_recovery(
    incident_type,
    target,
    *,
    origin="CONTROLLED_TEST",
    apply=False,
    approved=False,
):
    definitions = load_runbooks()

    result = {
        "incident_type": incident_type,
        "origin": origin,
        "target": target,
        "decision": "BLOCKED",
        "action": None,
        "risk": None,
    }

    if incident_type not in definitions:
        return result | {"reason": "UNKNOWN_INCIDENT"}

    definition = definitions[incident_type]
    result.update(definition)

    if not isinstance(target, str) or not re.fullmatch(
        r"bankops\.incidents\.recovery_[a-z0-9_]+",
        target,
    ):
        return result | {"reason": "UNSAFE_TARGET"}

    if not isinstance(apply, bool) or not isinstance(approved, bool):
        return result | {"reason": "INVALID_CONTROL_FLAGS"}

    if origin != "CONTROLLED_TEST" or definition["risk"] == "MANUAL":
        return result | {
            "decision": "RECOMMEND_ONLY",
            "reason": "MANUAL_INVESTIGATION_REQUIRED",
        }

    if not apply:
        return result | {
            "decision": "DRY_RUN",
            "reason": "NO_EXECUTION_REQUESTED",
        }

    if definition["risk"] == "HIGH" and not approved:
        return result | {"reason": "APPROVAL_REQUIRED"}

    return result | {
        "decision": "AUTHORIZED_SIMULATION",
        "reason": "POLICY_CHECKS_PASSED",
    }
