# Incident Memory and RAG

## Architecture

- Historical banking incident knowledge
- Approved recovery runbooks
- Verified synthetic recovery experiments
- Databricks hosted embedding model
- Exact cosine similarity search
- Persistent vector index
- Scoped retrieval and current-incident exclusion
- LangGraph investigation integration
- Evidence citation validation

## Measured retrieval results

| Metric | Result |
|---|---:|
| Knowledge documents | 25 |
| Embedding dimensions | 1024 |
| Evaluation queries | 10 |
| Top-1 hits | 8 |
| Top-3 hits | 10 |
| Hit@3 | 100.0% |
| MRR@3 | 0.8833 |
| RAG investigations | 3 |
| Citation validation | 3 |

## Governance

The knowledge corpus excludes unreviewed LLM-generated documents.
Retrieval excludes the current incident from historical memory.
Generated investigations are advisory only.
Recovery authorization remains independent of model output.

All generated assessments require human review.
Valid citations do not independently establish factual correctness.
Historical incident measurements must not be confused with current
incident observations. Recovery recommendations must follow approved
runbooks.

## Reproducibility

Run retrieval and RAG demonstrations using the configured BANKOPS
Databricks profile. Hosted model calls consume workspace resources.

The measured evidence is available in docs/evidence.
The retrieval benchmark uses ten curated queries and does not
establish general-purpose retrieval accuracy.
