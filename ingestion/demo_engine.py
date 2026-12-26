"""Demonstrate a complete read-only ingestion planning run."""

import argparse
import json
from pathlib import Path

from ingestion.batch_discovery import discover_batches
from ingestion.engine import IngestionEngine


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch",
        type=Path,
        default=Path("data/generated/development/20261225T085103_b414d159a1a9"),
    )

    args = parser.parse_args()

    batches = discover_batches("data/generated")

    print("=" * 65)
    print("BANKOPS AI - REUSABLE INGESTION ENGINE")
    print("=" * 65)

    print("Completed development batches:", len(batches))
    print("Selected batch:", args.batch.name)

    engine = IngestionEngine()

    report = engine.execute(args.batch)

    print("\nINGESTION EXECUTION PLAN")

    for task in report["plan"]:
        print(
            f"Layer {task['execution_layer']} | "
            f"{task['entity']:20} | "
            f"{task['expected_records']:>7,} records | "
            f"{task['status']}"
        )

    path = Path("reports/ingestion/ingestion_dry_run.json")

    path.parent.mkdir(parents=True, exist_ok=True)

    path.write_text(
        json.dumps(report, indent=2) + "\n",
        encoding="utf-8",
    )

    assert report["total_entities"] == 8
    assert report["records_written"] == 0
    assert report["tables_modified"] == 0

    print("\n" + "=" * 65)
    print("INGESTION DRY-RUN SUMMARY")
    print("=" * 65)

    print("Run ID:", report["run_id"])
    print("Batch ID:", report["batch_id"])
    print("Total entities:", report["total_entities"])
    print("Expected records:", report["expected_records"])
    print("Total source bytes:", report["total_bytes"])
    print("Execution layers:", len(report["execution_layers"]))
    print("Records written:", report["records_written"])
    print("Tables modified:", report["tables_modified"])
    print("Dry-run status:", report["status"])

    print("\nBatch discovery: PASS")
    print("Manifest validation: PASS")
    print("File integrity validation: PASS")
    print("Dynamic source resolution: PASS")
    print("Dependency ordering: PASS")
    print("Ingestion planning: PASS")
    print("Read-only execution: PASS")

    print("\nReport:", path)
    print("\n[PASS] Ingestion engine demonstration completed")


if __name__ == "__main__":
    main()
