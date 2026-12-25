"""Tests for controlled synthetic data corruption."""

from copy import deepcopy

import pytest

from chaos_engine.config import load_chaos_config
from chaos_engine.injector import inject_failure
from chaos_engine.runner import run_experiment, run_suite
from data_generator.pipeline import generate_dataset
from data_generator.quality.validate_dataset import (
    validate_dataset,
)

SCENARIOS = list(load_chaos_config()["scenarios"])


@pytest.fixture(scope="module")
def baseline():
    return generate_dataset("development")


@pytest.fixture(scope="module")
def suite(baseline):
    return run_suite(baseline)


def test_scenario_count():
    assert len(SCENARIOS) == 15


@pytest.mark.parametrize("scenario_id", SCENARIOS)
def test_expected_failure_detected(suite, scenario_id):

    result = next(
        item for item in suite["results"] if item["scenario_id"] == scenario_id
    )

    assert result["experiment_status"] == "PASS", result
    assert result["detected"] is True
    assert result["quality_status"] == "FAIL"


def test_complete_detection_rate(suite):
    assert suite["detection_rate"] == 100.0


def test_no_execution_errors(suite):
    assert suite["execution_errors"] == 0


def test_no_undetected_experiments(suite):
    assert suite["undetected_experiments"] == 0


def test_baseline_preserved(baseline):

    original = deepcopy(baseline)

    inject_failure(baseline, "CH001")
    inject_failure(baseline, "CH008")
    inject_failure(baseline, "CH014")

    assert baseline == original


def test_baseline_quality_preserved(baseline, suite):
    assert suite["total_experiments"] == 15
    assert validate_dataset(baseline)["status"] == "PASS"


def test_duplicate_injection_count(baseline):

    result = inject_failure(
        baseline,
        "CH001",
        rate=0.01,
    )

    assert result["manifest"]["affected_records"] == 100

    assert len(result["dataset"]["datasets"]["transactions"]) == 10100


def test_missing_record_injection_count(baseline):

    result = inject_failure(
        baseline,
        "CH007",
        rate=0.01,
    )

    assert len(result["dataset"]["datasets"]["transactions"]) == 9900


def test_missing_entity_injection(baseline):

    result = inject_failure(baseline, "CH008")

    assert "loans" not in result["dataset"]["datasets"]
    assert "loans" in baseline["datasets"]


def test_deterministic_corruption(baseline):

    first = inject_failure(baseline, "CH004")
    second = inject_failure(baseline, "CH004")

    assert first == second


def test_unknown_scenario(baseline):

    with pytest.raises(ValueError):
        inject_failure(baseline, "UNKNOWN")


@pytest.mark.parametrize("rate", [0, -0.01, 0.06, True, float("nan")])
def test_invalid_corruption_rate(baseline, rate):

    with pytest.raises(ValueError):
        inject_failure(baseline, "CH001", rate=rate)


def test_non_synthetic_dataset_rejected(baseline):

    dataset = deepcopy(baseline)
    dataset["metadata"]["synthetic_only"] = False

    with pytest.raises(ValueError):
        inject_failure(dataset, "CH001")


def test_experiment_manifest(baseline):

    result = run_experiment(baseline, "CH003")

    assert result["scenario_id"] == "CH003"
    assert result["severity"] == "CRITICAL"
    assert result["affected_records"] == 100
    assert result["elapsed_seconds"] >= 0
