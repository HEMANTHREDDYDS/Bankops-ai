"""Validate the cloud entrypoint before actual deployment."""

import json
import os
from pathlib import Path
from unittest.mock import patch

from streamlit.testing.v1 import AppTest


def validate_pages():
    pages = [
        "Overview",
        "Pipeline monitoring",
        "Incidents",
        "AI investigation",
        "Incident memory",
        "Recovery runbooks",
    ]

    results = []

    with patch.dict(os.environ, {}):
        for name in (
            "BANKOPS_API_KEY",
            "BANKOPS_API_MODE",
            "BANKOPS_API_URL",
        ):
            os.environ.pop(name, None)

        app = AppTest.from_file(
            Path("deployment/streamlit_app.py").resolve(),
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

            results.append(page)

            print(f"[PASS] Cloud entrypoint: {page}")

    return results


def main():
    pages = validate_pages()

    result = {
        "phase": "26.1-26.5",
        "target": "Streamlit Community Cloud",
        "backend_transport": "EMBEDDED_ASGI",
        "pages_validated": len(pages),
        "pages": pages,
        "external_backend_required": False,
        "databricks_credentials_required": False,
        "recovery_execution_enabled": False,
        "deployment_status": "NOT_YET_DEPLOYED",
        "status": "PASS",
    }

    path = Path("reports/deployment/phase_26_cloud_readiness.json")

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2) + "\n")

    print(json.dumps(result, indent=2))
    print("[PASS] Local cloud-readiness validation completed")


if __name__ == "__main__":
    main()
