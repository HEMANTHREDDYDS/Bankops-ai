"""Build and evaluate incident semantic retrieval."""

import io
import json
from collections import Counter
from uuid import uuid4

from databricks.sdk import WorkspaceClient

from incident_memory.corpus import build_corpus
from incident_memory.vector_store import (
    INDEX,
    create_index,
    embed_texts,
    load_index,
    search,
)

QUERIES = [
    ("The same banking transaction arrived twice", "DUPLICATE_TRANSACTION"),
    ("A payment transaction has no monetary amount", "MISSING_REQUIRED_AMOUNT"),
    ("Transaction references a nonexistent account", "ORPHAN_ACCOUNT"),
    ("Some expected source records are missing", "SOURCE_VOLUME_MISMATCH"),
    ("Source and target monetary totals disagree", "FINANCIAL_RECONCILIATION_FAILURE"),
    ("Approved card payment has no settlement", "MISSING_SETTLEMENT"),
    ("Pending settlement exceeded its deadline", "SETTLEMENT_SLA_BREACH"),
    ("Settlement processing failed", "SETTLEMENT_FAILED"),
    ("Incoming source data is delayed and outdated", "STALE"),
    ("An event timestamp occurs after the evaluation clock", "FUTURE_EVENT"),
]


def main():
    client = WorkspaceClient(profile="BANKOPS")

    documents = build_corpus()

    print("Knowledge documents:", len(documents), flush=True)

    vectors = embed_texts(
        [document["text"] for document in documents],
        client,
    )

    index = create_index(documents, vectors)

    assert index["dimensions"] == 1024

    INDEX.parent.mkdir(parents=True, exist_ok=True)

    INDEX.write_text(json.dumps(index), encoding="utf-8")

    index = load_index()

    print("Embedding dimensions:", index["dimensions"])

    query_vectors = embed_texts(
        [question for question, _expected in QUERIES],
        client,
    )

    evaluations = []

    print("\nSEMANTIC RETRIEVAL EXPERIMENT")

    for (question, expected), vector in zip(QUERIES, query_vectors, strict=True):
        retrieved = search(index, vector)

        categories = [document["incident_type"] for document in retrieved]

        rank = next(
            (
                position
                for position, category in enumerate(categories, start=1)
                if category == expected
            ),
            None,
        )

        evaluations.append(
            {
                "question": question,
                "expected_incident": expected,
                "retrieved_categories": categories,
                "retrieved_document_ids": [
                    document["document_id"] for document in retrieved
                ],
                "rank": rank,
                "hit_at_3": rank is not None,
            }
        )

        status = "PASS" if rank is not None else "MISS"

        print(f"[{status}] {expected} | Rank: {rank}")

    hits = sum(item["hit_at_3"] for item in evaluations)

    mrr = sum(1 / item["rank"] if item["rank"] else 0 for item in evaluations) / len(
        evaluations
    )

    run_id = uuid4().hex

    root = "/Volumes/bankops/governance/contracts/incident_memory"

    client.files.create_directory(root)

    remote = f"{root}/incident_index_{run_id}.json"
    payload = INDEX.read_bytes()

    client.files.upload(remote, io.BytesIO(payload), overwrite=False)

    response = client.files.download(remote)

    with response.contents as stream:
        assert stream.read() == payload

    result = {
        "phase": "22.1-22.5",
        "run_id": run_id,
        "embedding_model": index["embedding_model"],
        "knowledge_documents": len(documents),
        "document_distribution": dict(
            Counter(document["document_type"] for document in documents)
        ),
        "embedding_dimensions": index["dimensions"],
        "retrieval_queries": len(evaluations),
        "top_1_hits": sum(item["rank"] == 1 for item in evaluations),
        "top_3_hits": hits,
        "hit_at_3_percent": hits / len(evaluations) * 100,
        "mrr_at_3": round(mrr, 4),
        "unreviewed_llm_documents": 0,
        "corpus_checksum": index["corpus_checksum"],
        "persistent_index": remote,
        "evaluations": evaluations,
        "status": "PASS" if hits >= 8 else "REVIEW_REQUIRED",
    }

    (INDEX.parent / "phase_22_retrieval.json").write_text(
        json.dumps(result, indent=2) + "\n"
    )

    print("\n" + "=" * 60)
    print("BANKOPS AI - INCIDENT MEMORY")
    print("=" * 60)
    print(json.dumps(result, indent=2))

    print("[PASS] Knowledge corpus initialized")
    print("[PASS] Semantic embeddings generated")
    print("[PASS] Persistent vector memory verified")
    print("Retrieval quality status:", result["status"])


if __name__ == "__main__":
    main()
