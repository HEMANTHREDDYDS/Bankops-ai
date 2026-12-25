"""BankOps AI dataset generation command-line interface."""

import argparse
import json
from pathlib import Path

from data_generator.pipeline import generate_dataset
from data_generator.quality.validate_dataset import (
    validate_dataset,
)


def main() -> None:

    parser = argparse.ArgumentParser(
        description="BankOps AI synthetic banking generator"
    )

    parser.add_argument(
        "--profile",
        choices=[
            "development",
            "integration",
            "performance",
            "scale",
        ],
        default="development",
    )

    args = parser.parse_args()

    result = generate_dataset(args.profile)
    report = validate_dataset(result)

    metadata = result["metadata"]

    print("=" * 65)
    print("BANKOPS AI - UNIFIED DATA GENERATION PIPELINE")
    print("=" * 65)

    print("Profile:", metadata["profile"])
    print("Seed:", metadata["seed"])
    print("Synthetic only:", metadata["synthetic_only"])
    print("Reference:", metadata["reference_timestamp"])

    print("\nDATASET INVENTORY")

    for entity, count in metadata["entity_counts"].items():
        duration = metadata["entity_generation_seconds"][entity]

        print(f"{entity:20s} {count:>10,} records {duration:>8.4f}s")

    print("\nDATA QUALITY CHECKS")

    for check in report["checks"]:
        print(f"[{check['status']}] {check['check']}")

    print("\nQUALITY SUMMARY")

    print("Total records:", report["total_records"])
    print("Validated records:", report["validated_records"])
    print("Quality score:", report["quality_score"])
    print("Passed checks:", report["passed_checks"])
    print("Failed checks:", report["failed_checks"])
    print("Quality status:", report["status"])

    print(
        "Reconstructed customers:",
        report["current_customer_count"],
    )

    print(
        "Operational incidents:",
        report["operational_monitoring"]["total_issues"],
    )

    print(
        "Generation time:",
        metadata["generation_seconds"],
        "seconds",
    )

    directory = Path("reports/generation")
    directory.mkdir(parents=True, exist_ok=True)

    path = directory / f"{args.profile}_quality_report.json"

    payload = {
        "metadata": metadata,
        "quality": report,
    }

    path.write_text(
        json.dumps(payload, indent=2, default=str),
        encoding="utf-8",
    )

    print("\nQuality report:", path)

    if report["status"] != "PASS":
        print("[FAIL] Dataset quality gate blocked")
        raise SystemExit(1)

    print("[PASS] Dataset quality gate passed")


if __name__ == "__main__":
    main()
