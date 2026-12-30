"""Real MCP protocol integration test."""

import asyncio

from mcp_server.demo_client import run_demo


def test_mcp_protocol_integration():
    result = asyncio.run(run_demo())

    assert result["status"] == "PASS"
    assert result["tools_discovered"] == 6
    assert result["successful_tool_calls"] == 7
    assert result["invalid_requests_blocked"] == 3
    assert result["read_only_tools"] == 6
    assert result["langgraph_integration"] == "PASS"
    assert result["unrestricted_sql_available"] is False
    assert result["recovery_executed"] is False
