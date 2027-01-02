"""Read-only Unity Catalog data access."""

import json
import os
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementParameterListItem

QUERIES = {
    "overview": ("SELECT * FROM bankops.gold.banking_overview LIMIT 2"),
}


def read_query(name, warehouse_id=None, client=None, *, parameters=None):
    """Execute only predefined banking queries."""
    statement = QUERIES[name]
    warehouse_id = warehouse_id or os.environ["BANKOPS_WAREHOUSE_ID"]
    client = client or WorkspaceClient()

    execution = client.statement_execution

    response = execution.execute_statement(
        statement=statement,
        warehouse_id=warehouse_id,
        wait_timeout="30s",
        parameters=parameters,
    )

    deadline = time.monotonic() + 240

    while response.status.state.value in {"PENDING", "RUNNING"}:
        if time.monotonic() >= deadline:
            execution.cancel_execution(response.statement_id)
            raise TimeoutError("SQL warehouse query timed out")

        time.sleep(2)
        response = execution.get_statement(response.statement_id)

    state = response.status.state.value

    if state != "SUCCEEDED":
        raise RuntimeError(f"SQL query failed: {state}")

    if response.manifest.truncated:
        raise RuntimeError("Incomplete SQL results")

    if response.result.next_chunk_index is not None:
        raise RuntimeError("Unexpected multi-chunk result")

    columns = response.manifest.schema.columns
    rows = []

    for raw in response.result.data_array or []:
        row = {}

        for column, value in zip(columns, raw, strict=True):
            kind = column.type_name.value

            if value is not None:
                if kind in {"LONG", "INT", "SHORT", "BYTE"}:
                    value = int(value)
                elif kind in {"DOUBLE", "FLOAT"}:
                    value = float(value)

            row[column.name] = value

        rows.append(row)

    return rows


def get_live_overview(warehouse_id=None, client=None):
    """Retrieve and reconcile live Gold banking metrics."""
    rows = read_query("overview", warehouse_id, client)

    if len(rows) != 1:
        raise RuntimeError("Expected one banking overview record")

    metrics = rows[0]

    transaction_total = sum(
        metrics[key]
        for key in (
            "successful_transactions",
            "failed_transactions",
            "pending_transactions",
        )
    )

    if transaction_total != metrics["total_transactions"]:
        raise RuntimeError("Transaction reconciliation failed")

    balance = (
        metrics["opening_balance_pence"]
        + metrics["successful_credits_pence"]
        - metrics["successful_debits_pence"]
    )

    if balance != metrics["closing_balance_pence"]:
        raise RuntimeError("Account reconciliation failed")

    if (
        metrics["settled_gross_pence"] - metrics["settlement_fees_pence"]
        != metrics["settled_net_pence"]
    ):
        raise RuntimeError("Settlement reconciliation failed")

    return {
        "source": "LIVE_UNITY_CATALOG",
        "source_table": "bankops.gold.banking_overview",
        "metrics": metrics,
        "reconciliation": "PASS",
    }


QUERIES.update(
    {
        "health": """
        SELECT *
        FROM bankops.monitoring.medallion_health_runs
        ORDER BY checked_at DESC, run_id DESC
        LIMIT 1
    """,
        "quality": """
        SELECT *
        FROM bankops.monitoring.medallion_quality_checks
        WHERE run_id = :run_id
        ORDER BY entity, metric
        LIMIT 501
    """,
        "freshness": """
        SELECT *
        FROM bankops.monitoring.medallion_source_freshness
        WHERE run_id = :run_id
        ORDER BY entity
        LIMIT 501
    """,
        "workflow": """
        WITH latest AS (
            SELECT workflow_run_id
            FROM bankops.monitoring.workflow_task_audit
            ORDER BY checked_at DESC, workflow_run_id DESC
            LIMIT 1
        )
        SELECT w.workflow_run_id, w.stage, w.status, w.checked_at
        FROM bankops.monitoring.workflow_task_audit w
        JOIN latest l ON w.workflow_run_id = l.workflow_run_id
        ORDER BY w.checked_at, w.stage
        LIMIT 501
    """,
    }
)


def get_live_monitoring(warehouse_id=None, client=None):
    """Read the latest recorded monitoring run and its checks."""
    client = client or WorkspaceClient()

    health = read_query("health", warehouse_id, client)

    if len(health) != 1:
        raise RuntimeError("Monitoring health record unavailable")

    health = health[0]

    params = [
        StatementParameterListItem(
            name="run_id",
            value=health["run_id"],
            type="STRING",
        )
    ]

    quality = read_query("quality", warehouse_id, client, parameters=params)

    freshness = read_query("freshness", warehouse_id, client, parameters=params)

    workflow = read_query("workflow", warehouse_id, client)

    if any(len(rows) > 500 for rows in (quality, freshness, workflow)):
        raise RuntimeError("Monitoring result limit exceeded")

    return {
        "data_source": "LIVE_UNITY_CATALOG",
        "health": health,
        "quality_checks": quality,
        "source_freshness": freshness,
        "workflow_tasks": workflow,
    }


def main():
    result = get_live_overview(
        warehouse_id="6cd20d99aaa43bba",
        client=WorkspaceClient(profile="BANKOPS"),
    )

    print(json.dumps(result, indent=2))
    print("[PASS] Live SQL warehouse connection")
    print("[PASS] Transaction reconciliation")
    print("[PASS] Account balance reconciliation")
    print("[PASS] Settlement reconciliation")
    print("[PASS] Phase 27.3 completed")


if __name__ == "__main__":
    main()


QUERIES["incidents"] = """
WITH latest AS (
    SELECT run_id
    FROM bankops.incidents.medallion_incident_registry
    ORDER BY detected_at DESC, run_id DESC
    LIMIT 1
),
registry AS (
    SELECT r.*
    FROM bankops.incidents.medallion_incident_registry r
    JOIN latest l ON r.run_id = l.run_id
),
matched AS (
    SELECT DISTINCT
        r.incident_id,
        a.root_cause_hypothesis,
        a.recommended_action,
        a.evidence_type,
        a.metric_unit,
        a.affected_records,
        a.gross_exposure_pence
    FROM registry r
    JOIN bankops.incidents.root_cause_analysis a
      ON r.incident_id = a.incident_id
     AND r.actual_value = a.observed_value
     AND r.incident_type = a.incident_type
     AND r.origin = a.origin
     AND r.severity = a.severity
     AND r.status = a.incident_status
    WHERE a.execution_policy = 'RECOMMENDATION_ONLY'
),
ranked AS (
    SELECT *,
           COUNT(*) OVER (PARTITION BY incident_id) AS matches
    FROM matched
)
SELECT
    r.incident_id,
    r.incident_type,
    r.origin,
    r.severity,
    r.status AS incident_status,
    r.actual_value AS observed_value,
    r.expected_value,
    r.entity,
    r.detected_at,
    a.root_cause_hypothesis,
    a.recommended_action,
    a.evidence_type,
    a.metric_unit,
    a.affected_records,
    a.gross_exposure_pence
FROM registry r
LEFT JOIN ranked a
    ON r.incident_id = a.incident_id AND a.matches = 1
ORDER BY r.detected_at DESC, r.incident_id
LIMIT 501
"""


class LiveIncidentNotFound(LookupError):
    """Requested incident is not in the latest detection run."""


def incident_context(row):
    """Build a validated advisory-only agent context."""
    from agents.supervisor import Incident

    record = dict(row)

    record["root_cause_hypothesis"] = (
        record.get("root_cause_hypothesis")
        or "No matching root cause evidence. Investigation required."
    )
    record["recommended_action"] = (
        record.get("recommended_action")
        or "Review source evidence and obtain operational approval."
    )
    record["evidence_type"] = record.get("evidence_type") or "UNVERIFIED"
    record["metric_unit"] = record.get("metric_unit") or "UNKNOWN"

    if record["metric_unit"] == "UNKNOWN":
        if record["incident_type"] == "FINANCIAL_RECONCILIATION_FAILURE":
            record["metric_unit"] = "PENCE"
        elif record["origin"] == "SYNTHETIC_FRESHNESS":
            record["metric_unit"] = "SECONDS"

    record["execution_policy"] = "RECOMMENDATION_ONLY"

    return Incident.model_validate(record).model_dump()


def get_live_incidents(warehouse_id=None, client=None):
    rows = read_query("incidents", warehouse_id, client)

    if len(rows) > 500:
        raise RuntimeError("Incident query limit exceeded")

    records = [incident_context(row) for row in rows]
    identifiers = {record["incident_id"] for record in records}

    if len(identifiers) != len(records):
        raise RuntimeError("Duplicate incident identifiers")

    return records


def list_live_incidents(limit=10):
    records = get_live_incidents()

    return {
        "source": "LIVE_UNITY_CATALOG",
        "total_incidents": len(records),
        "incidents": [
            {
                key: row[key]
                for key in (
                    "incident_id",
                    "incident_type",
                    "severity",
                    "origin",
                )
            }
            for row in records[:limit]
        ],
    }


def get_live_incident(incident_id):
    for record in get_live_incidents():
        if record["incident_id"] == incident_id:
            return record

    raise LiveIncidentNotFound("Incident not found")


def recommend_live_recovery(incident):
    from runbooks.recovery_policy import plan_recovery

    plan = plan_recovery(
        incident["incident_type"],
        "bankops.incidents.recovery_agent_proposal",
        origin=incident["origin"],
        apply=False,
        approved=False,
    )

    if plan["decision"] not in {"DRY_RUN", "RECOMMEND_ONLY", "BLOCKED"}:
        raise RuntimeError("Unsafe recovery decision")

    return {
        "incident_id": incident["incident_id"],
        "plan": plan,
        "execution_authorized": False,
        "recovery_executed": False,
    }
