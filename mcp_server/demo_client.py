"""Validate real MCP client-server communication."""

import asyncio
import json
import sys
from importlib.metadata import version
from pathlib import Path
from uuid import uuid4

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from agents.supervisor import build_graph, investigate


async def call_tool(session, name, arguments=None):
    result = await session.call_tool(
        name,
        arguments=arguments or {},
    )

    if result.isError:
        raise RuntimeError(f"MCP tool failed: {name}")

    payload = result.structuredContent

    if payload is None:
        payload = json.loads(result.content[0].text)

    if not isinstance(payload, dict):
        raise TypeError("Expected structured MCP response")

    print(f"[PASS] MCP tool: {name}")

    return payload


async def run_demo():
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "mcp_server.server"],
    )

    expected_tools = {
        "get_banking_overview",
        "list_incidents",
        "get_incident_details",
        "get_recovery_runbook",
        "get_incident_memory",
        "recommend_recovery",
    }

    async with (
        stdio_client(params) as (read, write),
        ClientSession(read, write) as session,
    ):
        await session.initialize()

        print("[PASS] MCP protocol handshake")

        discovered = await session.list_tools()
        names = {tool.name for tool in discovered.tools}

        assert names == expected_tools

        assert all(tool.annotations.readOnlyHint for tool in discovered.tools)

        print("[PASS] Six read-only banking tools discovered")

        overview = await call_tool(session, "get_banking_overview")

        assert overview["metrics"]["total_transactions"] == 10000

        registry = await call_tool(session, "list_incidents", {"limit": 10})

        assert registry["total_incidents"] == 10

        duplicate = next(
            item
            for item in registry["incidents"]
            if item["incident_type"] == "DUPLICATE_TRANSACTION"
        )

        settlement = next(
            item
            for item in registry["incidents"]
            if item["incident_type"] == "MISSING_SETTLEMENT"
        )

        incident_id = duplicate["incident_id"]

        detail = await call_tool(
            session,
            "get_incident_details",
            {"incident_id": incident_id},
        )

        assert detail["incident"]["incident_id"] == incident_id

        await call_tool(
            session,
            "get_recovery_runbook",
            {"incident_type": "DUPLICATE_TRANSACTION"},
        )

        memory = await call_tool(
            session,
            "get_incident_memory",
            {"incident_type": "DUPLICATE_TRANSACTION"},
        )

        assert memory["total_documents"] >= 2

        recovery = await call_tool(
            session,
            "recommend_recovery",
            {"incident_id": incident_id},
        )

        manual = await call_tool(
            session,
            "recommend_recovery",
            {"incident_id": settlement["incident_id"]},
        )

        assert recovery["plan"]["decision"] == "DRY_RUN"
        assert manual["plan"]["decision"] == "RECOMMEND_ONLY"

        for response in (recovery, manual):
            assert response["execution_authorized"] is False
            assert response["recovery_executed"] is False

        invalid_requests = [
            (
                "get_incident_details",
                {"incident_id": "UNKNOWN"},
            ),
            (
                "list_incidents",
                {"limit": 1000},
            ),
            (
                "get_incident_memory",
                {"incident_type": "UNKNOWN"},
            ),
        ]

        blocked = 0

        for name, arguments in invalid_requests:
            result = await session.call_tool(name, arguments=arguments)

            assert result.isError

            blocked += 1

            print(f"[BLOCKED] Invalid request: {name}")

        assert "execute_sql" not in names
        assert "execute_recovery" not in names

        report = investigate(
            build_graph(),
            detail["incident"],
        )

        assert isinstance(report, dict)

        print("[PASS] MCP context integrated with LangGraph")

        return {
            "phase": "23.1-23.10",
            "run_id": uuid4().hex,
            "mcp_sdk_version": version("mcp"),
            "transport": "stdio",
            "registered_tools": sorted(names),
            "tools_discovered": len(names),
            "successful_tool_calls": 7,
            "invalid_requests_blocked": blocked,
            "banking_transactions": overview["metrics"]["total_transactions"],
            "registered_incidents": registry["total_incidents"],
            "retrieved_memory_documents": memory["total_documents"],
            "controlled_recovery_decision": recovery["plan"]["decision"],
            "operational_recovery_decision": manual["plan"]["decision"],
            "langgraph_integration": "PASS",
            "data_source": "VERSIONED_SYNTHETIC_EVIDENCE",
            "read_only_tools": len(names),
            "unrestricted_sql_available": False,
            "recovery_executed": False,
            "status": "PASS",
        }


def main():
    print("=" * 60)
    print("BANKOPS AI - MODEL CONTEXT PROTOCOL")
    print("=" * 60)

    result = asyncio.run(run_demo())

    path = Path("reports/mcp/phase_23_results.json")
    path.parent.mkdir(parents=True, exist_ok=True)

    path.write_text(json.dumps(result, indent=2) + "\n")

    print("\n" + json.dumps(result, indent=2))

    print("\n[PASS] MCP client-server communication")
    print("[PASS] Banking tool discovery")
    print("[PASS] Structured tool responses")
    print("[PASS] Recovery authorization protection")
    print("[PASS] Invalid request protection")
    print("[PASS] LangGraph integration")
    print("[PASS] Phase 23 experiment completed")


if __name__ == "__main__":
    main()
