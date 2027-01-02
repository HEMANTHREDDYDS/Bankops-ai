"""Self-contained public portfolio demonstration."""

import os
import secrets
import sys
from importlib import import_module
from pathlib import Path


def main():
    root = str(Path(__file__).resolve().parents[1])

    if root not in sys.path:
        sys.path.insert(0, root)

    os.environ["BANKOPS_API_MODE"] = "EMBEDDED"

    os.environ.setdefault(
        "BANKOPS_API_KEY",
        secrets.token_urlsafe(32),
    )

    dashboard = import_module("frontend.app")
    dashboard.main()


if __name__ == "__main__":
    main()
