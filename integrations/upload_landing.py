"""Command-line interface for verified landing-zone uploads."""

import argparse
import json
from pathlib import Path
from time import perf_counter

from integrations.databricks_client import get_workspace_client
from integrations.landing_upload import (
    load_landing_config,
    upload_batch,
)


def main() -> None:

    parser = argparse.ArgumentParser(description="BankOps AI landing-zone uploader")

    parser.add_argument(
        "--batch",
        type=Path,
        required=True,
        help="Path to a completed local export batch",
    )

    parser.add_argument(
        "--apply",
        action="store_true",
        help="Perform the actual Databricks upload",
    )

    args = parser.parse_args()

    config = load_landing_config()

    started = perf_counter()

    client = get_workspace_client(config["databricks_profile"]) if args.apply else None

    report = upload_batch(
        client,
        args.batch,
        dry_run=not args.apply,
    )

    print("=" * 65)
    print("BANKOPS AI - DATABRICKS LANDING UPLOAD")
    print("=" * 65)

    print("Mode:", "APPLY" if args.apply else "DRY RUN")
    print("Batch:", report["batch_id"])
    print("Profile:", report["profile"])
    print("Destination:", report["destination"])
    print("Synthetic only:", report["synthetic_only"])

    print("\nUPLOAD INVENTORY")

    for entry in report["files"]:
        print(
            entry["remote_path"],
            entry["size_bytes"],
            "bytes",
        )

    print("\nUPLOAD SUMMARY")

    for key in (
        "total_records",
        "total_data_files",
        "uploaded_files",
        "reused_files",
        "verified_files",
        "status",
    ):
        print(f"{key}: {report[key]}")

    report["elapsed_seconds"] = round(
        perf_counter() - started,
        6,
    )

    directory = Path(config["report_directory"])
    directory.mkdir(parents=True, exist_ok=True)

    mode = "apply" if args.apply else "dry_run"

    path = directory / (f"{report['batch_id']}_{mode}.json")

    path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    print("Elapsed seconds:", report["elapsed_seconds"])
    print("Upload report:", path)

    if not args.apply:
        print("[PASS] Dry run completed; no remote writes")
    else:
        print("[PASS] Remote batch integrity verified")


if __name__ == "__main__":
    main()
