"""Execute and evaluate controlled chaos experiments."""

from time import perf_counter

from chaos_engine.config import load_chaos_config
from chaos_engine.injector import inject_failure
from data_generator.quality.validate_dataset import (
    validate_dataset,
)


def run_experiment(
    baseline: dict,
    scenario_id: str,
    rate: float | None = None,
) -> dict:
    """Run one isolated data corruption experiment."""

    started = perf_counter()

    injection = inject_failure(
        baseline,
        scenario_id,
        rate,
    )

    manifest = injection["manifest"]

    try:
        report = validate_dataset(injection["dataset"])

    except Exception as error:  # noqa: BLE001
        # Record validator crashes separately from detections.
        return {
            **manifest,
            "experiment_status": "ERROR",
            "detected": False,
            "quality_status": "ERROR",
            "error_type": type(error).__name__,
            "error": str(error),
            "elapsed_seconds": round(perf_counter() - started, 6),
        }

    failed_checks = [
        check["check"] for check in report["checks"] if check["status"] == "FAIL"
    ]

    detected = (
        report["status"] == "FAIL" and manifest["expected_check"] in failed_checks
    )

    return {
        **manifest,
        "experiment_status": ("PASS" if detected else "FAIL"),
        "detected": detected,
        "quality_status": report["status"],
        "quality_score": report["quality_score"],
        "failed_checks": failed_checks,
        "quality_issues": len(report["issues"]),
        "elapsed_seconds": round(perf_counter() - started, 6),
    }


def run_suite(baseline: dict) -> dict:
    """Execute every configured scenario independently."""

    baseline_report = validate_dataset(baseline)

    if baseline_report["status"] != "PASS":
        raise ValueError("Clean baseline failed validation")

    config = load_chaos_config()

    results = [
        run_experiment(baseline, scenario_id) for scenario_id in config["scenarios"]
    ]

    detected = sum(result["detected"] for result in results)

    errors = sum(result["experiment_status"] == "ERROR" for result in results)

    total = len(results)

    return {
        "status": ("PASS" if detected == total else "FAIL"),
        "total_experiments": total,
        "detected_experiments": detected,
        "undetected_experiments": total - detected - errors,
        "execution_errors": errors,
        "detection_rate": round(detected / total * 100, 2),
        "baseline_quality_score": (baseline_report["quality_score"]),
        "results": results,
    }
