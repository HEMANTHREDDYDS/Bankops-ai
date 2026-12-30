"""Validate recorded Phase 22 experimental evidence."""

import json
from pathlib import Path

EVIDENCE = Path("docs/evidence")


def load_result(filename):
    return json.loads((EVIDENCE / filename).read_text())


def test_retrieval_evidence():
    result = load_result("phase_22_retrieval_results.json")

    assert result["status"] == "PASS"
    assert result["knowledge_documents"] == 25
    assert result["embedding_dimensions"] == 1024
    assert result["retrieval_queries"] == 10
    assert result["top_1_hits"] == 8
    assert result["top_3_hits"] == 10
    assert result["unreviewed_llm_documents"] == 0


def test_rag_evidence():
    result = load_result("phase_22_rag_results.json")

    assert result["status"] == "PASS"
    assert result["rag_investigations"] == 3
    assert result["citation_validation_passed"] == 3
    assert result["human_review_required"] == 3


def test_rag_execution_safety():
    result = load_result("phase_22_rag_results.json")

    assert result["recovery_executed"] is False
    assert result["factual_quality_certified"] is False

    for report in result["investigations"]:
        analysis = report["rag_analysis"]

        assert analysis["execution_authorized"] is False
        assert analysis["human_review_required"] is True

        retrieved_ids = {
            document["document_id"] for document in analysis["retrieved_documents"]
        }

        assert analysis["citations"]
        assert set(analysis["citations"]).issubset(retrieved_ids)
