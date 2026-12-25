"""Execute isolated banking performance benchmarks."""

import argparse
import json
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from statistics import median

from benchmarks.config import load_benchmark_config
from benchmarks.resources import validate_resources

PROFILES = [
    "development",
    "integration",
    "performance",
    "scale",
]


def run_worker(
    profile: str,
    include_export: bool,
) -> dict:
    """Run a benchmark in an isolated Python process."""

    command = [
        sys.executable,
        "-m",
        "benchmarks.worker",
        "--profile",
        profile,
    ]

    if include_export:
        command.append("--export")

    completed = subprocess.run(
        command,
        capture_output=True,
        text=True,
        check=True,
    )

    return json.loads(completed.stdout)


def summarise_runs(runs: list[dict]) -> dict:
    """Aggregate repeated benchmark measurements."""

    if not runs:
        raise ValueError("No benchmark results")

    metrics = [
        "generation_seconds",
        "validation_seconds",
        "elapsed_seconds",
        "cpu_seconds",
        "generation_records_per_second",
        "end_to_end_records_per_second",
        "peak_memory_mib",
        "export_seconds",
    ]

    summary = {
        "profile": runs[0]["profile"],
        "total_records": runs[0]["total_records"],
        "repetitions": len(runs),
        "quality_status": (
            "PASS" if all(run["quality_status"] == "PASS" for run in runs) else "FAIL"
        ),
    }

    for metric in metrics:
        values = [run[metric] for run in runs if run[metric] is not None]

        if values:
            summary[f"median_{metric}"] = round(median(values), 6)

            summary[f"max_{metric}"] = max(values)

    return summary


def main() -> None:
    config = load_benchmark_config()

    parser = argparse.ArgumentParser(description="BankOps AI benchmark orchestrator")

    parser.add_argument(
        "--profile",
        choices=PROFILES,
        default="development",
    )

    parser.add_argument(
        "--repetitions",
        type=int,
        default=config["repetitions"],
    )

    parser.add_argument(
        "--export",
        action="store_true",
    )

    args = parser.parse_args()

    if not 1 <= args.repetitions <= 5:
        parser.error("Repetitions must be between 1 and 5")

    print("=" * 65)
    print("BANKOPS AI - PERFORMANCE BENCHMARK")
    print("=" * 65)

    print("Profile:", args.profile)
    print("Repetitions:", args.repetitions)
    print("Export enabled:", args.export)

    resources = validate_resources(
        args.profile,
        include_export=args.export,
        repetitions=args.repetitions,
    )

    print("\nRESOURCE SAFETY CHECK")

    for key, value in resources.items():
        print(f"{key}: {value}")

    runs = []

    for index in range(args.repetitions):
        print(
            f"\nRunning experiment {index + 1}/{args.repetitions}",
            flush=True,
        )

        result = run_worker(
            args.profile,
            args.export,
        )

        runs.append(result)

        print("Records:", result["total_records"])
        print("Generation:", result["generation_seconds"], "s")
        print("Validation:", result["validation_seconds"], "s")
        print("Peak RAM:", result["peak_memory_mib"], "MiB")
        print("Quality:", result["quality_status"])

    summary = summarise_runs(runs)

    report = {
        "created_at": datetime.now(UTC).isoformat(),
        "summary": summary,
        "resources": resources,
        "runs": runs,
    }

    directory = Path(config["report_directory"])
    directory.mkdir(parents=True, exist_ok=True)

    path = directory / f"{args.profile}_benchmark.json"

    path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    print("\nBENCHMARK SUMMARY")

    for key, value in summary.items():
        print(f"{key}: {value}")

    print("\nReport:", path)
    print("[PASS] Benchmark completed")


if __name__ == "__main__":
    main()
