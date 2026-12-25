"""Analyse measured BankOps AI scalability results."""

import itertools
import json
import math
from datetime import UTC, datetime
from pathlib import Path

REPORT_DIRECTORY = Path("reports/benchmarks")

PROFILES = (
    "development",
    "integration",
    "performance",
    "scale",
)


def load_results(directory: Path) -> list[dict]:
    """Load available benchmark reports in profile order."""

    results = []

    for profile in PROFILES:
        path = directory / f"{profile}_benchmark.json"

        if not path.is_file():
            continue

        report = json.loads(path.read_text(encoding="utf-8"))

        summary = report["summary"]
        runs = report["runs"]

        if summary["profile"] != profile:
            raise ValueError("Benchmark profile mismatch")

        if not runs:
            raise ValueError("Benchmark has no experiments")

        export_enabled = any(run["export_seconds"] is not None for run in runs)

        results.append(
            {
                "profile": profile,
                "total_records": summary["total_records"],
                "transactions": runs[0]["entity_counts"]["transactions"],
                "repetitions": summary["repetitions"],
                "generation_seconds": summary["median_generation_seconds"],
                "validation_seconds": summary["median_validation_seconds"],
                "elapsed_seconds": summary["median_elapsed_seconds"],
                "peak_memory_mib": summary["median_peak_memory_mib"],
                "generation_throughput": summary[
                    "median_generation_records_per_second"
                ],
                "quality_status": summary["quality_status"],
                "export_enabled": export_enabled,
            }
        )

    return results


def scaling_exponent(
    previous_size: int,
    current_size: int,
    previous_metric: float,
    current_metric: float,
) -> float:
    """Estimate local power-law scaling exponent."""

    if (
        min(
            previous_size,
            current_size,
            previous_metric,
            current_metric,
        )
        <= 0
    ):
        raise ValueError("Scaling inputs must be positive")

    if current_size <= previous_size:
        raise ValueError("Dataset size must increase")

    return math.log(current_metric / previous_metric) / math.log(
        current_size / previous_size
    )


def compare_profiles(
    previous: dict,
    current: dict,
) -> dict:
    """Compare two measured benchmark profiles."""

    previous_size = previous["total_records"]
    current_size = current["total_records"]

    generation_growth = current["generation_seconds"] / previous["generation_seconds"]

    validation_growth = current["validation_seconds"] / previous["validation_seconds"]

    memory_growth = current["peak_memory_mib"] / previous["peak_memory_mib"]

    return {
        "from_profile": previous["profile"],
        "to_profile": current["profile"],
        "record_growth": round(current_size / previous_size, 4),
        "generation_growth": round(generation_growth, 4),
        "validation_growth": round(validation_growth, 4),
        "memory_growth": round(memory_growth, 4),
        "generation_exponent": round(
            scaling_exponent(
                previous_size,
                current_size,
                previous["generation_seconds"],
                current["generation_seconds"],
            ),
            4,
        ),
        "validation_exponent": round(
            scaling_exponent(
                previous_size,
                current_size,
                previous["validation_seconds"],
                current["validation_seconds"],
            ),
            4,
        ),
        "memory_comparable": (previous["export_enabled"] == current["export_enabled"]),
        "throughput_change_percent": round(
            (current["generation_throughput"] / previous["generation_throughput"] - 1)
            * 100,
            2,
        ),
    }


def analyse_results(results: list[dict]) -> dict:
    """Produce a consolidated scalability report."""

    if not results:
        raise ValueError("No benchmark reports found")

    comparisons = [
        compare_profiles(previous, current)
        for previous, current in itertools.pairwise(results)
    ]

    all_passed = all(result["quality_status"] == "PASS" for result in results)

    largest = max(
        results,
        key=lambda result: result["total_records"],
    )

    million_transactions = any(
        result["transactions"] >= 1_000_000 and result["quality_status"] == "PASS"
        for result in results
    )

    return {
        "created_at": datetime.now(UTC).isoformat(),
        "profiles_tested": len(results),
        "largest_dataset": largest["total_records"],
        "largest_transaction_count": max(result["transactions"] for result in results),
        "million_transaction_milestone": (million_transactions),
        "quality_status": ("PASS" if all_passed else "FAIL"),
        "profiles": results,
        "comparisons": comparisons,
    }


def main() -> None:
    results = load_results(REPORT_DIRECTORY)
    report = analyse_results(results)

    print("=" * 70)
    print("BANKOPS AI - SCALABILITY ANALYSIS")
    print("=" * 70)

    for result in results:
        print(f"\nPROFILE: {result['profile']}")

        for key, value in result.items():
            if key != "profile":
                print(f"  {key}: {value}")

    print("\nSCALABILITY COMPARISONS")

    for comparison in report["comparisons"]:
        print(f"\n{comparison['from_profile']} -> {comparison['to_profile']}")

        for key, value in comparison.items():
            if key not in {
                "from_profile",
                "to_profile",
            }:
                print(f"  {key}: {value}")

    print("\nMILESTONE SUMMARY")

    for key in (
        "profiles_tested",
        "largest_dataset",
        "largest_transaction_count",
        "million_transaction_milestone",
        "quality_status",
    ):
        print(f"{key}: {report[key]}")

    path = REPORT_DIRECTORY / "scalability_report.json"

    path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    print("\nReport:", path)

    if report["quality_status"] != "PASS":
        raise SystemExit(1)

    print("[PASS] Scalability analysis completed")


if __name__ == "__main__":
    main()
