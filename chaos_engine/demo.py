"""BankOps AI controlled chaos engineering demonstration."""

import argparse
import json
from pathlib import Path

from chaos_engine.config import load_chaos_config
from chaos_engine.runner import run_experiment, run_suite
from data_generator.pipeline import generate_dataset


def main() -> None:

    config = load_chaos_config()

    parser = argparse.ArgumentParser(description="BankOps AI chaos engineering")

    parser.add_argument(
        "--scenario",
        choices=["all", *config["scenarios"]],
        default="all",
    )

    args = parser.parse_args()

    baseline = generate_dataset("development")

    print("=" * 70)
    print("BANKOPS AI - CONTROLLED CHAOS ENGINEERING")
    print("=" * 70)

    print(
        "Baseline records:",
        baseline["metadata"]["total_records"],
    )

    print("Synthetic only: True")

    if args.scenario == "all":
        report = run_suite(baseline)
        results = report["results"]
    else:
        report = run_experiment(
            baseline,
            args.scenario,
        )
        results = [report]

    print("\nEXPERIMENT RESULTS")

    for result in results:
        print(
            f"[{result['experiment_status']}] "
            f"{result['scenario_id']} "
            f"{result['scenario_name']} "
            f"affected={result['affected_records']}"
        )

        print(
            "  Expected:",
            result["expected_check"],
        )

        print(
            "  Detected:",
            result["detected"],
        )

        print(
            "  Failed checks:",
            result.get("failed_checks", []),
        )

        if result.get("error"):
            print("  Error:", result["error"])

    if args.scenario == "all":
        print("\nCHAOS ENGINEERING SUMMARY")

        for key in (
            "total_experiments",
            "detected_experiments",
            "undetected_experiments",
            "execution_errors",
            "detection_rate",
            "status",
        ):
            print(f"{key}: {report[key]}")

    directory = Path(config["chaos"]["report_directory"])

    directory.mkdir(parents=True, exist_ok=True)

    path = directory / (f"chaos_{args.scenario}_report.json")

    path.write_text(
        json.dumps(report, indent=2, default=str),
        encoding="utf-8",
    )

    print("\nExperiment report:", path)

    passed = all(result["detected"] for result in results)

    if not passed:
        raise SystemExit(1)

    print("[PASS] All requested failures detected")


if __name__ == "__main__":
    main()
