"""Benchmark synthetic banking generation and validation."""

import argparse
import json
import platform
import resource
from pathlib import Path
from time import perf_counter, process_time

from data_generator.exporters.dataset_exporter import export_dataset
from data_generator.pipeline import generate_dataset
from data_generator.quality.validate_dataset import validate_dataset


def peak_memory_mib() -> float:
    """Return process peak resident memory in MiB."""

    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

    if platform.system() == "Darwin":
        return peak / 1024**2

    return peak / 1024


def benchmark_profile(
    profile: str,
    include_export: bool = False,
) -> dict:
    """Measure one banking dataset profile."""

    started = perf_counter()
    cpu_started = process_time()

    generation_started = perf_counter()

    dataset = generate_dataset(profile)

    generation_seconds = perf_counter() - generation_started

    generation_memory = peak_memory_mib()

    validation_started = perf_counter()

    quality = validate_dataset(dataset)

    validation_seconds = perf_counter() - validation_started

    validation_memory = peak_memory_mib()

    if quality["status"] != "PASS":
        raise ValueError("Benchmark quality gate failed")

    export_seconds = None
    export_bytes = None
    export_directory = None

    if include_export:
        export_started = perf_counter()

        exported = export_dataset(
            dataset,
            Path("data/generated/benchmarks"),
        )

        export_seconds = perf_counter() - export_started

        export_bytes = exported["manifest"]["total_bytes"]

        export_directory = exported["directory"]

    elapsed = perf_counter() - started

    records = quality["total_records"]

    return {
        "profile": profile,
        "synthetic_only": True,
        "total_records": records,
        "entity_counts": {
            name: len(rows) for name, rows in dataset["datasets"].items()
        },
        "generation_seconds": round(generation_seconds, 6),
        "validation_seconds": round(validation_seconds, 6),
        "export_seconds": (
            round(export_seconds, 6) if export_seconds is not None else None
        ),
        "elapsed_seconds": round(elapsed, 6),
        "cpu_seconds": round(process_time() - cpu_started, 6),
        "generation_records_per_second": round(records / generation_seconds, 2),
        "end_to_end_records_per_second": round(records / elapsed, 2),
        "generation_peak_memory_mib": round(generation_memory, 2),
        "validation_peak_memory_mib": round(validation_memory, 2),
        "peak_memory_mib": round(peak_memory_mib(), 2),
        "export_bytes": export_bytes,
        "export_directory": export_directory,
        "quality_score": quality["quality_score"],
        "quality_status": quality["status"],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="BankOps AI benchmark worker")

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

    parser.add_argument(
        "--export",
        action="store_true",
    )

    args = parser.parse_args()

    result = benchmark_profile(
        args.profile,
        include_export=args.export,
    )

    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
