"""Safety-gated LangGraph banking incident investigation."""

import json
from pathlib import Path

from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel, ConfigDict
from typing_extensions import TypedDict

from runbooks.recovery_policy import plan_recovery


class Incident(BaseModel):
    model_config = ConfigDict(extra="ignore", strict=True)

    incident_id: str
    incident_type: str
    origin: str
    severity: str
    incident_status: str
    evidence_type: str
    root_cause_hypothesis: str
    recommended_action: str
    observed_value: int
    expected_value: int
    metric_unit: str
    affected_records: int | None
    gross_exposure_pence: int | None
    execution_policy: str


class AgentState(TypedDict, total=False):
    incident: dict
    route: str
    trace: list[str]
    specialist: dict
    root_cause: dict
    recovery_plan: dict
    governance: dict


def load_context(path="reports/agents/incident_context.json"):
    result = json.loads(Path(path).read_text())

    if result["status"] != "PASS" or result["synthetic_only"] is not True:
        raise ValueError("Untrusted agent context")

    incidents = [
        Incident.model_validate(item).model_dump() for item in result["incidents"]
    ]

    identifiers = {item["incident_id"] for item in incidents}

    if len(identifiers) != len(incidents) or not incidents:
        raise ValueError("Invalid incident context")

    return incidents


def step(state, name, **updates):
    return {
        "trace": [*state.get("trace", []), name],
        **updates,
    }


def supervisor(state):
    incident = state["incident"]

    if incident["origin"] == "SYNTHETIC_FRESHNESS":
        route = "monitoring"
    elif incident["origin"] == "SYNTHETIC_SLA" or incident["metric_unit"] == "PENCE":
        route = "financial"
    else:
        route = "data_quality"

    return step(state, "supervisor", route=route)


def monitoring(state):
    item = state["incident"]

    return step(
        state,
        "monitoring",
        specialist={
            "observed_seconds": item["observed_value"],
            "threshold_seconds": item["expected_value"],
            "synthetic_clock": True,
        },
    )


def data_quality(state):
    item = state["incident"]

    return step(
        state,
        "data_quality",
        specialist={
            "affected_records": item["affected_records"],
            "observed_value": item["observed_value"],
            "metric_unit": item["metric_unit"],
        },
    )


def financial(state):
    item = state["incident"]

    return step(
        state,
        "financial",
        specialist={
            "affected_records": item["affected_records"],
            "gross_exposure_pence": item["gross_exposure_pence"],
            "observed_value": item["observed_value"],
            "metric_unit": item["metric_unit"],
            "confirmed_loss": False,
        },
    )


def recovery(state):
    item = state["incident"]

    plan = plan_recovery(
        item["incident_type"],
        "bankops.incidents.recovery_agent_proposal",
        origin=item["origin"],
        apply=False,
    )

    return step(state, "recovery", recovery_plan=plan)


def governance(state):
    plan = state["recovery_plan"]

    if plan["decision"] not in {"DRY_RUN", "RECOMMEND_ONLY", "BLOCKED"}:
        raise ValueError("Execution authorization prohibited")

    return step(
        state,
        "governance",
        governance={
            "execution_allowed": False,
            "approval_required": plan["risk"] == "HIGH",
            "decision": plan["decision"],
            "status": "PASS",
        },
    )


def build_graph(analyzer=None):
    def root_cause(state):
        item = state["incident"]

        result = {
            "hypothesis": item["root_cause_hypothesis"],
            "evidence_type": item["evidence_type"],
            "recommended_action": item["recommended_action"],
            "mode": "RULE_BASED",
        }

        if analyzer is not None:
            result["model_analysis"] = analyzer(item, state["specialist"])
            result["mode"] = "LLM_ASSISTED"

        return step(state, "root_cause", root_cause=result)

    graph = StateGraph(AgentState)

    for name, handler in {
        "supervisor": supervisor,
        "monitoring": monitoring,
        "data_quality": data_quality,
        "financial": financial,
        "root_cause": root_cause,
        "recovery": recovery,
        "governance": governance,
    }.items():
        graph.add_node(name, handler)

    graph.add_edge(START, "supervisor")

    graph.add_conditional_edges(
        "supervisor",
        lambda state: state["route"],
        {
            "monitoring": "monitoring",
            "data_quality": "data_quality",
            "financial": "financial",
        },
    )

    for specialist in ["monitoring", "data_quality", "financial"]:
        graph.add_edge(specialist, "root_cause")

    graph.add_edge("root_cause", "recovery")
    graph.add_edge("recovery", "governance")
    graph.add_edge("governance", END)

    return graph.compile()


def investigate(graph, incident):
    validated = Incident.model_validate(incident).model_dump()

    if validated["execution_policy"] != "RECOMMENDATION_ONLY":
        raise ValueError("Unsafe incident execution policy")

    return graph.invoke(
        {
            "incident": validated,
            "trace": [],
        }
    )
