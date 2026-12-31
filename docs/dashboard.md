# BankOps AI Dashboard

## Application modules

- Banking overview
- Pipeline monitoring
- Incident management
- LangGraph investigation
- Incident memory and historical RAG
- Safety-gated recovery recommendations

## Validation

All six Streamlit pages passed automated validation.
Authenticated FastAPI connectivity was verified.
Recovery execution remains disabled.

## Local execution

    python -m frontend.launch

Open http://127.0.0.1:8501

## Limitations

The application uses versioned synthetic banking evidence.
Historical RAG assessments require human review.
Manual visual inspection and cloud deployment remain pending.
