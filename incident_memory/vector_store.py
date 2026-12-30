"""Persistent exact cosine-similarity incident retrieval."""

import hashlib
import json
from pathlib import Path

import numpy as np
from databricks.sdk import WorkspaceClient

MODEL = "databricks-gte-large-en"

INDEX = Path("reports/memory/incident_index.json")


def normalize(vectors):
    matrix = np.asarray(vectors, dtype=np.float64)

    if matrix.ndim != 2 or not np.isfinite(matrix).all():
        raise ValueError("Invalid embedding matrix")

    norms = np.linalg.norm(matrix, axis=1, keepdims=True)

    if np.any(norms == 0):
        raise ValueError("Zero embedding vector")

    return matrix / norms


def embed_texts(texts, client=None):
    client = client or WorkspaceClient(profile="BANKOPS")

    vectors = []

    for start in range(0, len(texts), 8):
        batch = texts[start : start + 8]

        response = client.serving_endpoints.query(
            name=MODEL,
            input=batch,
        ).as_dict()

        records = sorted(
            response["data"],
            key=lambda row: row["index"],
        )

        if [row["index"] for row in records] != list(range(len(batch))):
            raise ValueError("Embedding response index mismatch")

        vectors.extend(row["embedding"] for row in records)

    return normalize(vectors)


def corpus_checksum(documents):
    return hashlib.sha256(json.dumps(documents, sort_keys=True).encode()).hexdigest()


def create_index(documents, vectors):
    matrix = normalize(vectors)

    if len(documents) != len(matrix):
        raise ValueError("Document-vector count mismatch")

    return {
        "embedding_model": MODEL,
        "dimensions": matrix.shape[1],
        "corpus_checksum": corpus_checksum(documents),
        "documents": documents,
        "vectors": matrix.tolist(),
    }


def load_index(path=INDEX):
    index = json.loads(Path(path).read_text())

    if index["embedding_model"] != MODEL:
        raise ValueError("Embedding model mismatch")

    if index["corpus_checksum"] != corpus_checksum(index["documents"]):
        raise ValueError("Knowledge corpus integrity mismatch")

    matrix = normalize(index["vectors"])

    if matrix.shape != (
        len(index["documents"]),
        index["dimensions"],
    ):
        raise ValueError("Vector index dimension mismatch")

    return index


def search(index, query_vector, top_k=3):
    matrix = normalize(index["vectors"])
    query = normalize([query_vector])[0]

    if matrix.shape[1] != len(query):
        raise ValueError("Query embedding dimension mismatch")

    if top_k < 1:
        raise ValueError("Invalid retrieval limit")

    scores = matrix @ query

    indices = np.argsort(-scores, kind="stable")[:top_k]

    return [
        index["documents"][position] | {"similarity_score": float(scores[position])}
        for position in indices
    ]
