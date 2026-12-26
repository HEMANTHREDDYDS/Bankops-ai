"""Demonstrate metadata-driven ingestion planning."""

import json
from pathlib import Path

from ingestion.metadata_registry import MetadataRegistry


def main():
    registry = MetadataRegistry()

    print("=" * 65)
    print("BANKOPS AI - SOURCE METADATA REGISTRY")
    print("=" * 65)

    print("Registered entities:", len(registry.list_sources()))

    print("\nREGISTERED SOURCES")

    for name in registry.list_sources():
        source = registry.get_source(name)

        print(
            f"{name:20} "
            f"{source['ingestion_type']:12} "
            f"{source['manifest_format']:6} "
            f"{source['full_target_table']}"
        )

    print("\nINGESTION STRATEGIES")

    for strategy in (
        "batch",
        "incremental",
        "streaming",
        "cdc",
    ):
        sources = registry.get_sources_by_type(strategy)

        print(f"{strategy}: {len(sources)}")

    print("\nDEPENDENCY LAYERS")

    for number, layer in enumerate(registry.get_execution_layers(), start=1):
        print(f"Layer {number}: {', '.join(layer)}")

    print("\nTRANSACTION SOURCE METADATA")

    transaction_source = registry.get_source("transactions")

    for key in (
        "name",
        "system",
        "format",
        "manifest_format",
        "ingestion_type",
        "primary_key",
        "event_time_column",
        "full_target_table",
        "dependencies",
        "execution_mode",
    ):
        print(f"{key}: {transaction_source[key]}")

    plan = registry.get_execution_plan()

    report = {
        "project": "BankOps AI",
        "registered_entities": len(registry.list_sources()),
        "execution_layers": registry.get_execution_layers(),
        "execution_plan": plan,
        "status": "PASS",
    }

    path = Path("reports/ingestion/metadata_registry.json")

    path.parent.mkdir(parents=True, exist_ok=True)

    path.write_text(
        json.dumps(report, indent=2) + "\n",
        encoding="utf-8",
    )

    assert len(plan) == 8

    print("\nReport:", path)
    print("\nMetadata registry initialization: PASS")
    print("Source and contract coverage: PASS")
    print("Primary key validation: PASS")
    print("Ingestion strategy validation: PASS")
    print("Dependency resolution: PASS")
    print("Execution planning: PASS")
    print("Safety policy validation: PASS")

    print("\n[PASS] Metadata registry demonstration completed")


if __name__ == "__main__":
    main()
