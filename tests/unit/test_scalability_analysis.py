"""Tests for measured scalability analysis."""

from copy import deepcopy

import pytest

from benchmarks.analyse import (
    analyse_results,
    compare_profiles,
    load_results,
    scaling_exponent,
)


@pytest.fixture
def baseline():
    return {
        "profile": "integration",
        "total_records": 100_000,
        "transactions": 50_000,
        "repetitions": 1,
        "generation_seconds": 1.0,
        "validation_seconds": 0.5,
        "elapsed_seconds": 1.5,
        "peak_memory_mib": 500,
        "generation_throughput": 100_000,
        "quality_status": "PASS",
        "export_enabled": False,
    }


@pytest.fixture
def larger(baseline):
    result = deepcopy(baseline)

    result.update(
        {
            "profile": "scale",
            "total_records": 2_000_000,
            "transactions": 1_000_000,
            "generation_seconds": 20.0,
            "validation_seconds": 10.0,
            "elapsed_seconds": 30.0,
            "peak_memory_mib": 10_000,
        }
    )

    return result


def test_linear_scaling():
    assert scaling_exponent(100, 1000, 1, 10) == pytest.approx(1.0)


def test_quadratic_scaling():
    assert scaling_exponent(100, 1000, 1, 100) == pytest.approx(2.0)


def test_constant_scaling():
    assert scaling_exponent(100, 1000, 1, 1) == pytest.approx(0.0)


def test_sublinear_scaling():
    assert scaling_exponent(100, 400, 1, 2) == pytest.approx(0.5)


@pytest.mark.parametrize(
    "values",
    [
        (0, 100, 1, 2),
        (100, 1000, 0, 2),
        (100, 100, 1, 2),
        (1000, 100, 1, 2),
    ],
)
def test_invalid_scaling_inputs(values):
    with pytest.raises(ValueError):
        scaling_exponent(*values)


def test_record_growth(baseline, larger):
    result = compare_profiles(baseline, larger)

    assert result["record_growth"] == 20


def test_generation_growth(baseline, larger):
    result = compare_profiles(baseline, larger)

    assert result["generation_growth"] == 20
    assert result["generation_exponent"] == 1


def test_validation_growth(baseline, larger):
    result = compare_profiles(baseline, larger)

    assert result["validation_growth"] == 20
    assert result["validation_exponent"] == 1


def test_memory_growth(baseline, larger):
    result = compare_profiles(baseline, larger)

    assert result["memory_growth"] == 20


def test_memory_comparability(baseline, larger):
    larger["export_enabled"] = True

    result = compare_profiles(baseline, larger)

    assert result["memory_comparable"] is False


def test_throughput_stability(baseline, larger):
    result = compare_profiles(baseline, larger)

    assert result["throughput_change_percent"] == 0


def test_million_transaction_milestone(
    baseline,
    larger,
):
    report = analyse_results([baseline, larger])

    assert report["million_transaction_milestone"]
    assert report["largest_dataset"] == 2_000_000


def test_milestone_not_reached(baseline):
    report = analyse_results([baseline])

    assert not report["million_transaction_milestone"]


def test_failed_quality(baseline, larger):
    larger["quality_status"] = "FAIL"

    report = analyse_results([baseline, larger])

    assert report["quality_status"] == "FAIL"
    assert not report["million_transaction_milestone"]


def test_empty_results_rejected():
    with pytest.raises(ValueError, match="No benchmark"):
        analyse_results([])


def test_missing_reports(tmp_path):
    assert load_results(tmp_path) == []


def test_single_profile(baseline):
    report = analyse_results([baseline])

    assert report["profiles_tested"] == 1
    assert report["comparisons"] == []
