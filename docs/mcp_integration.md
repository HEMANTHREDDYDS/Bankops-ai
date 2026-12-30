# Model Context Protocol Integration

## Architecture

BankOps AI uses the official MCP Python SDK with a local stdio
transport to expose controlled banking tools.

## Registered tools

| Tool | Purpose |
|---|---|
| get_banking_overview | Banking KPI snapshot |
| list_incidents | Incident discovery |
| get_incident_details | Individual incident investigation |
| get_recovery_runbook | Configured recovery policy |
| get_incident_memory | Historical incident evidence |
| recommend_recovery | Advisory recovery planning |

## Verified results

| Metric | Result |
|---|---:|
| MCP SDK | 1.30.0 |
| Registered tools | 6 |
| Successful calls | 7 |
| Invalid requests blocked | 3 |
| Banking transactions represented | 10000 |
| Registered incidents | 10 |
| LangGraph integration | PASS |

## Security boundaries

- Read-only synthetic evidence snapshots
- Validated incident identifiers
- Bounded retrieval requests
- No unrestricted SQL
- No recovery execution
- Independent recovery policy enforcement

The MCP client supplies verified incident context to the LangGraph
supervisor. The current implementation uses local stdio communication.
Remote authentication, live Databricks queries and autonomous tool
selection are not part of this implementation.

## Execution

Install requirements-mcp.txt alongside the existing project dependencies.

Run:

    python -m mcp_server.demo_client
