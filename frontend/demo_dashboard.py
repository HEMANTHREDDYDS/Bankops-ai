"""Test dashboard pages against an actual loopback backend."""

import json
import os
from pathlib import Path
from unittest.mock import patch

from streamlit.testing.v1 import AppTest

from frontend.launch import running_backend


def main():
    pages = [
        "Overview",
        "Pipeline monitoring",
        "Incidents",
        "AI investigation",
        "Incident memory",
        "Recovery runbooks",
    ]

    results = []

    print("=" * 60)
    print("BANKOPS AI - DASHBOARD VALIDATION")
    print("=" * 60)

    with running_backend() as environment, patch.dict(os.environ, environment):
        app = AppTest.from_file(
            Path("frontend/app.py").resolve(),
            default_timeout=30,
        ).run()

        for page in pages:
            app.sidebar.radio[0].set_value(page).run()

            assert not app.exception, str(app.exception)
            assert not app.error, str(app.error)

            if page == "AI investigation":
                app.button[0].click().run()

                assert not app.exception
                assert not app.error

                assert any(
                    "Investigation completed" in item.value for item in app.success
                )

            results.append(
                {
                    "page": page,
                    "status": "PASS",
                }
            )

            print(f"[PASS] Dashboard page: {page}")

    result = {
        "phase": "25.1-25.10",
        "framework": "Streamlit",
        "total_pages": len(pages),
        "validated_pages": len(results),
        "backend_transport": "LOCAL_HTTP",
        "authentication": "PASS",
        "investigation_button": "PASS",
        "recovery_execution_enabled": False,
        "data_source": "VERSIONED_SYNTHETIC_EVIDENCE",
        "page_results": results,
        "status": "PASS",
    }

    path = Path("reports/dashboard/phase_25_results.json")
    path.parent.mkdir(parents=True, exist_ok=True)

    path.write_text(json.dumps(result, indent=2) + "\n")

    print(json.dumps(result, indent=2))
    print("[PASS] Dashboard validation completed")


if __name__ == "__main__":
    main()
