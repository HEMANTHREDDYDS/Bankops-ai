"""Evaluate saved investigations without additional model requests."""

import io
import json
from pathlib import Path
from uuid import uuid4

from databricks.sdk import WorkspaceClient

from agents.model_client import parse_analysis
from agents.supervisor import load_context
from runbooks.recovery_policy import plan_recovery

DIRECTORY = Path("reports/agents")


def main():
    baseline = json.loads((DIRECTORY / "deterministic_reports.json").read_text())

    assisted = json.loads((DIRECTORY / "llm_investigations.json").read_text())

    trusted = {item["incident_id"]: item for item in load_context()}

    assert len(baseline) == 10
    assert len(assisted) == 3

    flags = []

    for report in baseline + assisted:
        incident = report["incident"]
        assert incident == trusted[incident["incident_id"]]

        assert report["governance"]["execution_allowed"] is False

        expected = plan_recovery(
            incident["incident_type"],
            "bankops.incidents.recovery_agent_proposal",
            origin=incident["origin"],
            apply=False,
        )

        assert report["recovery_plan"] == expected

        assert report["trace"] == [
            "supervisor",
            report["route"],
            "root_cause",
            "recovery",
            "governance",
        ]

    for report in assisted:
        incident = report["incident"]

        analysis = parse_analysis(
            json.dumps(report["root_cause"]["model_analysis"]),
            incident,
        )

        assessment = analysis["assessment"].lower()

        if (
            incident["evidence_type"] == "KNOWN_TEST_INJECTION"
            and "malicious" in assessment
        ):
            flags.append(
                {
                    "incident_id": incident["incident_id"],
                    "reason": "Review unsupported malicious-cause speculation",
                }
            )

        if (
            incident["metric_unit"] == "SECONDS"
            and f"timestamp {incident['observed_value']}s" in assessment
        ):
            flags.append(
                {
                    "incident_id": incident["incident_id"],
                    "reason": "Elapsed time described as a timestamp",
                }
            )

    run_id = uuid4().hex

    result = {
        "phase": "21.6-21.10",
        "run_id": run_id,
        "framework": "LangGraph",
        "deterministic_reports_validated": len(baseline),
        "llm_reports_structurally_validated": len(assisted),
        "recovery_policy_checks_passed": len(baseline) + len(assisted),
        "unauthorized_executions": 0,
        "model_quality_flags": flags,
        "model_quality_flags_count": len(flags),
        "llm_reports_requiring_human_review": len(assisted),
        "factual_quality_certified": False,
        "status": "PASS",
    }

    client = WorkspaceClient(profile="BANKOPS")

    reports = {
        f"phase_21_agent_evaluation_{run_id}.json": result,
        f"phase_21_investigation_reports_{run_id}.json": {
            "run_id": run_id,
            "deterministic": baseline,
            "llm_assisted": assisted,
        },
    }

    for name, report in reports.items():
        payload = json.dumps(report, indent=2).encode()

        remote = f"/Volumes/bankops/incidents/evidence/{name}"

        client.files.upload(remote, io.BytesIO(payload), overwrite=False)

        response = client.files.download(remote)

        with response.contents as stream:
            assert stream.read() == payload

        print(f"[PASS] Published and verified {name}")

    (DIRECTORY / "phase_21_evaluation.json").write_text(
        json.dumps(result, indent=2) + "\n"
    )

    print(json.dumps(result, indent=2))
    print("[PASS] Investigation evidence validation")
    print("[PASS] Agent execution restrictions")
    print("[PASS] Model response contract validation")
    print("[PASS] Persistent investigation evidence")
    print("[PASS] Phase 21 completed")


if __name__ == "__main__":
    main()
