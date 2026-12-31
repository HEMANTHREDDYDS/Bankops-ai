"""Dashboard integration tests."""

from pathlib import Path

from streamlit.testing.v1 import AppTest

from frontend.launch import running_backend


def test_dashboard_pages(monkeypatch):
    pages = [
        "Overview",
        "Pipeline monitoring",
        "Incidents",
        "AI investigation",
        "Incident memory",
        "Recovery runbooks",
    ]

    with running_backend() as environment:
        for name in ("BANKOPS_API_KEY", "BANKOPS_API_URL"):
            monkeypatch.setenv(name, environment[name])

        app = AppTest.from_file(
            Path("frontend/app.py").resolve(),
            default_timeout=30,
        ).run()

        for page in pages:
            app.sidebar.radio[0].set_value(page).run()

            assert not app.exception
            assert not app.error

            if page == "AI investigation":
                app.button[0].click().run()
                assert not app.exception
                assert not app.error
                assert any(
                    "Investigation completed" in item.value for item in app.success
                )
