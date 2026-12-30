"""Build a trusted synthetic banking knowledge corpus."""

import json
from pathlib import Path

from runbooks.recovery_policy import load_runbooks

EVIDENCE = Path("docs/evidence")


def load_evidence(name):
    result = json.loads((EVIDENCE / name).read_text())

    if result["status"] != "PASS":
        raise ValueError("Evidence validation failed")

    return result


def build_corpus():
    context = load_evidence("phase_21_incident_context.json")
    recovery = load_evidence("phase_20_recovery_results.json")

    if context["synthetic_only"] is not True:
        raise ValueError("Non-synthetic context prohibited")

    definitions = load_runbooks()

    documents = []
    recommendations = {}

    for item in context["incidents"]:
        category = item["incident_type"]
        recommendations[category] = item["recommended_action"]

        documents.append(
            {
                "document_id": f"INC-{item['incident_id'][:16]}",
                "incident_type": category,
                "document_type": "INCIDENT",
                "evidence_level": item["evidence_type"],
                "source": "docs/evidence/phase_21_incident_context.json",
                "text": (
                    f"{category.replace('_', ' ')}. "
                    f"Severity: {item['severity']}. "
                    f"Evidence type: {item['evidence_type']}. "
                    f"Hypothesis: {item['root_cause_hypothesis']}. "
                    f"Observed: {item['observed_value']} "
                    f"{item['metric_unit']}. "
                    f"Recommendation: {item['recommended_action']}."
                ),
            }
        )

    for category, definition in definitions.items():
        recommendation = recommendations.get(
            category,
            "Investigate timestamp, timezone and evaluation clock.",
        )

        documents.append(
            {
                "document_id": f"RUNBOOK-{category}",
                "incident_type": category,
                "document_type": "RUNBOOK",
                "evidence_level": "APPROVED_POLICY_DEFINITION",
                "source": "configs/recovery_runbooks.yaml",
                "text": (
                    f"{category.replace('_', ' ')} recovery runbook. "
                    f"Action: {definition['action'].replace('_', ' ')}. "
                    f"Risk: {definition['risk']}. "
                    f"Recommendation: {recommendation}. "
                    "Dry-run by default. Operational actions require review."
                ),
            }
        )

    for item in recovery["scenario_results"]:
        category = item["scenario"]

        if item["status"] != "PASS":
            raise ValueError("Unverified recovery experiment")

        documents.append(
            {
                "document_id": f"RECOVERY-{category}",
                "incident_type": category,
                "document_type": "RECOVERY_EXPERIMENT",
                "evidence_level": "VERIFIED_CONTROLLED_RECOVERY",
                "source": "docs/evidence/phase_20_recovery_results.json",
                "text": (
                    f"{category.replace('_', ' ')} controlled recovery. "
                    f"Action: {definitions[category]['action'].replace('_', ' ')}. "
                    f"Affected records: {item['affected_records']}. "
                    f"Recovered records: {item['recovered_records']}. "
                    f"Financial difference: "
                    f"{item['financial_difference_pence']} pence. "
                    "Synthetic recovery validated successfully."
                ),
            }
        )

    identifiers = {item["document_id"] for item in documents}

    if len(identifiers) != len(documents):
        raise ValueError("Duplicate knowledge documents")

    return documents
