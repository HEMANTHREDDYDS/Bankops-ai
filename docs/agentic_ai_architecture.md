# Agentic AI Investigation Platform

## Architecture

BankOps AI uses LangGraph to coordinate seven specialist agent roles.

- Supervisor agent
- Monitoring agent
- Data quality agent
- Financial agent
- Root cause agent
- Recovery agent
- Governance agent

The supervisor uses deterministic incident routing.
Specialist agents use structured banking investigation evidence.
The root cause agent integrates a Databricks-hosted foundation model.

## Model integration

- Foundation model: databricks-gpt-oss-20b
- Orchestration framework: LangGraph
- Agent roles: 7
- Deterministic investigations: 10
- Live LLM-assisted investigations: 3
- Recovery policy validations: 13
- Unauthorized executions: 0

## Safety and evaluation

The agent system does not execute arbitrary SQL or autonomous recovery.

LLM output is advisory and cannot override deterministic recovery policy.
Input schemas, model response contracts and governance decisions are validated.

Two targeted model-quality flags were identified:
- Elapsed time described as a timestamp.
- Unsupported speculation about malicious activity.

All three LLM reports require human review.
Structural validation does not establish comprehensive factual accuracy.
The response guardrails were strengthened after the initial model experiments.

## Evidence

- [Incident context](evidence/phase_21_incident_context.json)
- [Agent execution](evidence/phase_21_graph_results.json)
- [Agent evaluation](evidence/phase_21_agent_evaluation.json)
- [Investigation reports](evidence/phase_21_investigations.json)
