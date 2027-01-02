"""BankOps AI operations intelligence dashboard."""

import pandas as pd
import streamlit as st

from frontend.api_client import ApiError, request

PAGES = [
    "Overview",
    "Pipeline monitoring",
    "Incidents",
    "AI investigation",
    "Incident memory",
    "Recovery runbooks",
]


def pounds(value):
    if value is None:
        return "Not reported"

    return f"£{value / 100:,.2f}"


def get(path):
    return request(f"/api/v1/{path}")


def choose_incident(records, key):
    labels = {
        row["incident_id"]: (
            f"{row['incident_type'].replace('_', ' ').title()}"
            f" · {row['incident_id'][:8]}"
        )
        for row in records
    }

    return st.selectbox(
        "Select incident",
        options=list(labels),
        format_func=labels.get,
        key=key,
    )


def overview():
    st.title("Banking overview")
    result = get("overview")

    if result["source"] == "LIVE_UNITY_CATALOG":
        st.caption("Live Unity Catalog banking metrics")
    else:
        st.caption("Verified historical banking snapshot")

    metrics = result["metrics"]

    cards = st.columns(4)

    cards[0].metric(
        "Transactions",
        f"{metrics['total_transactions']:,}",
        border=True,
    )
    cards[1].metric(
        "Success rate",
        f"{metrics['success_rate_percent']:.2f}%",
        border=True,
    )
    cards[2].metric(
        "Customers",
        f"{metrics['total_customers']:,}",
        border=True,
    )
    cards[3].metric(
        "Accounts",
        f"{metrics['total_accounts']:,}",
        border=True,
    )

    financial = st.columns(3)

    financial[0].metric(
        "Closing account balances",
        pounds(metrics["closing_balance_pence"]),
        border=True,
    )
    financial[1].metric(
        "Loan outstanding",
        pounds(metrics["loan_outstanding_pence"]),
        border=True,
    )
    financial[2].metric(
        "Completed settlement value",
        pounds(metrics["settled_net_pence"]),
        border=True,
    )

    left, right = st.columns(2)

    with left:
        st.subheader("Transaction outcomes")

        chart = pd.DataFrame(
            {
                "Status": ["Successful", "Failed", "Pending"],
                "Transactions": [
                    metrics["successful_transactions"],
                    metrics["failed_transactions"],
                    metrics["pending_transactions"],
                ],
            }
        ).set_index("Status")

        st.bar_chart(chart, color="#087F8C")

    with right:
        st.subheader("Financial reconciliation")

        st.dataframe(
            [
                {
                    "Measure": "Opening balances",
                    "Amount": pounds(metrics["opening_balance_pence"]),
                },
                {
                    "Measure": "Successful credits",
                    "Amount": pounds(metrics["successful_credits_pence"]),
                },
                {
                    "Measure": "Successful debits",
                    "Amount": pounds(metrics["successful_debits_pence"]),
                },
                {
                    "Measure": "Closing balances",
                    "Amount": pounds(metrics["closing_balance_pence"]),
                },
            ],
            hide_index=True,
            width="stretch",
        )

    st.caption("All amounts are denominated in GBP.")


def monitoring():
    st.title("Pipeline monitoring")

    result = get("monitoring")

    if result["data_source"] == "LIVE_UNITY_CATALOG":
        health = result["health"]

        st.caption("Latest recorded monitoring run from Unity Catalog")

        columns = st.columns(4)
        columns[0].metric("Health", health["health_status"])
        columns[1].metric("Quality score", health["quality_score"])
        columns[2].metric("Failed checks", health["failed_checks"])
        columns[3].metric("Freshness alerts", health["freshness_alerts"])

        st.caption(f"Last checked: {health['checked_at']}")

        for title, key in [
            ("Data quality checks", "quality_checks"),
            ("Source freshness", "source_freshness"),
            ("Workflow tasks", "workflow_tasks"),
        ]:
            st.subheader(title)
            st.dataframe(result[key], hide_index=True, width="stretch")

        return

    silver = result["silver"]
    gold = result["gold"]

    columns = st.columns(3)

    columns[0].metric(
        "Bronze records",
        f"{silver['bronze_records']:,}",
        border=True,
    )
    columns[1].metric(
        "Silver records",
        f"{silver['silver_records']:,}",
        border=True,
    )
    columns[2].metric(
        "Gold tables",
        gold["gold_tables"],
        border=True,
    )

    st.subheader("Entity quality")

    st.dataframe(
        [
            {
                "Entity": name.replace("_", " ").title(),
                "Records": count,
                "Invalid records": silver["quality_results"][name]["invalid_records"],
                "Duplicates": silver["quality_results"][name]["duplicate_records"],
            }
            for name, count in silver["silver_record_counts"].items()
        ],
        hide_index=True,
        width="stretch",
    )

    if silver["quality_gate"] == "PASS":
        st.success("Recorded Silver quality gate passed")
    else:
        st.warning("Recorded quality gate requires investigation")

    for label, field in [
        ("Source freshness and monitoring", "monitoring"),
        ("Operational incident detection", "incidents"),
        ("Workflow execution evidence", "workflow"),
    ]:
        with st.expander(label):
            st.json(result[field])


def incidents():
    st.title("Incident management")

    records = get("incidents")["incidents"]

    severities = sorted({row["severity"] for row in records})

    severity = st.selectbox(
        "Filter severity",
        ["All", *severities],
    )

    filtered = [
        row for row in records if severity == "All" or row["severity"] == severity
    ]

    st.metric("Matching incidents", len(filtered))

    if not filtered:
        st.info("No incidents match the selected filter.")
        return

    st.dataframe(
        pd.DataFrame(filtered),
        hide_index=True,
        width="stretch",
    )

    selected = choose_incident(filtered, "incident_details")

    detail = get(f"incidents/{selected}")["incident"]

    values = st.columns(3)

    values[0].metric("Severity", detail["severity"])
    values[1].metric("Observed value", detail["observed_value"])
    values[2].metric("Expected value", detail["expected_value"])

    st.caption(f"Measurement unit: {detail['metric_unit']}")

    st.subheader("Root cause assessment")
    st.write(detail["root_cause_hypothesis"])

    st.subheader("Recommended action")
    st.write(detail["recommended_action"])

    st.metric(
        "Gross exposure — not confirmed loss",
        pounds(detail["gross_exposure_pence"]),
    )


def ai_investigation():
    st.title("AI investigation")

    st.info(
        "Runs LangGraph deterministic investigation. Recovery execution is disabled."
    )

    selected = choose_incident(
        get("incidents")["incidents"],
        "investigation_incident",
    )

    if st.button(
        "Run investigation",
        type="primary",
        key="run_investigation",
    ):
        with st.spinner("Investigating incident..."):
            st.session_state[f"investigation_{selected}"] = request(
                f"/api/v1/incidents/{selected}/investigate",
                method="POST",
            )

    result = st.session_state.get(f"investigation_{selected}")

    if result:
        st.success("Investigation completed — advisory only")
        st.json(result["investigation"])


def incident_memory():
    st.title("Incident memory")
    st.caption("Historical knowledge and saved RAG evidence")

    records = get("incidents")["incidents"]

    category = st.selectbox(
        "Incident category",
        sorted({row["incident_type"] for row in records}),
    )

    evidence = get(f"memory/{category}")

    st.metric(
        "Matching knowledge documents",
        evidence["total_documents"],
    )

    for document in evidence["documents"]:
        with st.expander(document["document_id"]):
            st.json(document)

    st.subheader("Saved RAG investigations")

    st.warning(
        "Historical LLM assessments require human review. "
        "Valid citations do not certify factual accuracy."
    )

    for report in get("rag")["investigations"]:
        with st.expander(report["incident_type"].replace("_", " ").title()):
            st.write(report["assessment"])
            st.write("Evidence citations")
            st.write(report["citations"])


def recovery_runbooks():
    st.title("Recovery recommendations")

    selected = choose_incident(
        get("incidents")["incidents"],
        "recovery_incident",
    )

    record = get(f"incidents/{selected}")["incident"]

    result = get(f"incidents/{selected}/recovery-plan")
    plan = result["plan"]

    columns = st.columns(2)
    columns[0].metric("Policy decision", plan["decision"])
    columns[1].metric("Risk", plan.get("risk", "Not reported"))

    st.warning("Advisory mode only. No recovery will be executed.")

    st.subheader("Configured recovery runbook")

    st.json(get(f"runbooks/{record['incident_type']}")["runbook"])

    with st.expander("Recovery policy details", expanded=True):
        st.json(plan)


def main():
    st.set_page_config(
        page_title="BankOps AI",
        page_icon="🏦",
        layout="wide",
    )

    st.sidebar.title("BankOps AI")
    st.sidebar.caption("Operations Intelligence")

    page = st.sidebar.radio("Navigation", PAGES)

    try:
        health = request("/health")

        if health["status"] != "ok":
            st.error("BankOps API is not healthy.")
            st.stop()

        st.sidebar.success("API connected")

        st.sidebar.caption(
            (
                "Live banking, monitoring and incidents. Historical RAG memory."
                if health["data_source"] == "MIXED_LIVE_AND_HISTORICAL_EVIDENCE"
                else "Synthetic historical evidence."
            )
            + " Recovery execution disabled."
        )

        views = {
            "Overview": overview,
            "Pipeline monitoring": monitoring,
            "Incidents": incidents,
            "AI investigation": ai_investigation,
            "Incident memory": incident_memory,
            "Recovery runbooks": recovery_runbooks,
        }

        views[page]()

    except ApiError as error:
        st.error(str(error))
        st.info("Start the application using frontend.launch.")


if __name__ == "__main__":
    main()
