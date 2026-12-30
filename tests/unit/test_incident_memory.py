"""Unit tests for incident retrieval and RAG safeguards."""

import json

import numpy as np
import pytest

from incident_memory.rag import scoped_index, validate_response
from incident_memory.vector_store import normalize, search


@pytest.fixture
def sample_index():
    return {
        "documents": [
            {
                "document_id": "INC-001",
                "incident_type": "STALE",
            },
            {
                "document_id": "RUNBOOK-STALE",
                "incident_type": "STALE",
            },
            {
                "document_id": "RUNBOOK-OTHER",
                "incident_type": "OTHER",
            },
        ],
        "vectors": [
            [1.0, 0.0],
            [0.8, 0.6],
            [0.0, 1.0],
        ],
    }


def test_vector_normalization():
    vectors = normalize([[3.0, 4.0]])

    assert np.linalg.norm(vectors[0]) == pytest.approx(1.0)


def test_similarity_ranking(sample_index):
    results = search(
        sample_index,
        [1.0, 0.0],
        top_k=2,
    )

    assert results[0]["document_id"] == "INC-001"
    assert results[1]["document_id"] == "RUNBOOK-STALE"


def test_scoped_retrieval(sample_index):
    result = scoped_index(sample_index, "STALE")

    assert len(result["documents"]) == 2


def test_current_incident_exclusion(sample_index):
    result = scoped_index(
        sample_index,
        "STALE",
        exclude_id="INC-001",
    )

    assert len(result["documents"]) == 1
    assert result["documents"][0]["document_id"] == "RUNBOOK-STALE"


def test_unknown_incident_blocked(sample_index):
    with pytest.raises(ValueError, match="No evidence available"):
        scoped_index(sample_index, "UNKNOWN")


@pytest.fixture
def incident():
    return {
        "incident_type": "STALE",
        "evidence_type": "HYPOTHESIS",
    }


@pytest.fixture
def response(incident):
    return {
        **incident,
        "assessment": "Inspect upstream delivery timestamps.",
        "citations": ["RUNBOOK-STALE"],
    }


def test_valid_citations(sample_index, incident, response):
    result = validate_response(
        json.dumps(response),
        incident,
        sample_index["documents"],
    )

    assert result == response


def test_hallucinated_citation(sample_index, incident, response):
    response["citations"] = ["UNKNOWN-DOCUMENT"]

    with pytest.raises(ValueError, match="Unknown evidence citation"):
        validate_response(
            json.dumps(response),
            incident,
            sample_index["documents"],
        )


def test_missing_citations(sample_index, incident, response):
    response["citations"] = []

    with pytest.raises(ValueError, match="Missing evidence citations"):
        validate_response(
            json.dumps(response),
            incident,
            sample_index["documents"],
        )


def test_duplicate_citations(sample_index, incident, response):
    response["citations"] = ["RUNBOOK-STALE"] * 2

    with pytest.raises(ValueError, match="Duplicate evidence citations"):
        validate_response(
            json.dumps(response),
            incident,
            sample_index["documents"],
        )


def test_incident_identity_protection(sample_index, incident, response):
    response["incident_type"] = "OTHER"

    with pytest.raises(ValueError, match="Invalid incident_type"):
        validate_response(
            json.dumps(response),
            incident,
            sample_index["documents"],
        )
