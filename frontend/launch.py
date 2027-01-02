"""Launch a local authenticated backend and dashboard."""

import os
import secrets
import socket
import subprocess
import sys
import time
from contextlib import contextmanager, suppress
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]


@contextmanager
def running_backend():
    """Start a temporary local backend and clean up on exit."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    environment = os.environ.copy()
    environment["BANKOPS_API_MODE"] = "HTTP"

    environment["BANKOPS_API_KEY"] = secrets.token_urlsafe(32)
    environment["BANKOPS_API_URL"] = f"http://127.0.0.1:{port}"

    command = [
        sys.executable,
        "-m",
        "uvicorn",
        "backend.api:app",
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
        "--log-level",
        "warning",
    ]

    with subprocess.Popen(
        command,
        cwd=ROOT,
        env=environment,
    ) as process:
        try:
            for _ in range(100):
                if process.poll() is not None:
                    raise RuntimeError("Backend stopped unexpectedly")

                with suppress(httpx.HTTPError):
                    response = httpx.get(
                        environment["BANKOPS_API_URL"] + "/health",
                        timeout=1,
                        trust_env=False,
                    )

                    if response.status_code == 200:
                        break

                time.sleep(0.2)

            else:
                raise RuntimeError("Backend startup timed out")

            yield environment

        finally:
            if process.poll() is None:
                process.terminate()

                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def main():
    with running_backend() as environment:
        print("BankOps API:", environment["BANKOPS_API_URL"])
        print("Dashboard: http://127.0.0.1:8501")

        with suppress(KeyboardInterrupt):
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "streamlit",
                    "run",
                    "frontend/app.py",
                    "--server.address",
                    "127.0.0.1",
                    "--server.port",
                    "8501",
                ],
                cwd=ROOT,
                env=environment,
                check=True,
            )


if __name__ == "__main__":
    main()
