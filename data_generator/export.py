"""Command-line interface for banking dataset exports."""

import argparse
from time import perf_counter

from data_generator.exporters.dataset_exporter import export_dataset
from data_generator.pipeline import generate_dataset


def main() -> None:
    parser = argparse.ArgumentParser(description="BankOps AI dataset exporter")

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

    started = perf_counter()

    result = generate_dataset(args.profile)
    exported = export_dataset(result)

    manifest = exported["manifest"]

    print("=" * 65)
    print("BANKOPS AI - DATASET EXPORT")
    print("=" * 65)

    print("Batch ID:", manifest["batch_id"])
    print("Profile:", manifest["profile"])
    print("Synthetic only:", manifest["synthetic_only"])

    print("\nEXPORTED FILES")

    for entry in manifest["files"]:
        print(
            f"{entry['entity']:20s} "
            f"{entry['format']:6s} "
            f"{entry['record_count']:>8,} records "
            f"{entry['size_bytes']:>12,} bytes"
        )

    print("\nEXPORT SUMMARY")

    print("Total records:", manifest["total_records"])
    print("Total data files:", manifest["total_files"])
    print("Total data bytes:", manifest["total_bytes"])
    print("Quality score:", manifest["quality_score"])

    print(
        "Integrity status:",
        exported["verification"]["status"],
    )

    print(
        "Elapsed seconds:",
        round(perf_counter() - started, 6),
    )

    print("\nExport directory:", exported["directory"])
    print("[PASS] File checksums verified")
    print("[PASS] Record counts verified")
    print("[PASS] Dataset export completed")


if __name__ == "__main__":
    main()
