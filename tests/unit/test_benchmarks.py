"""Tests for benchmark configuration and resource safety."""

from copy import deepcopy

import pytest

from benchmarks.config import (
    load_benchmark_config,
    validate_benchmark_config,
)
from benchmarks.resources import validate_resources
from benchmarks.run import summarise_runs
from benchmarks.worker import peak_memory_mib


@pytest.fixture
def config():
    return deepcopy(load_benchmark_config())


@pytest.fixture
def run():
    return {
        "profile": "development",
        "total_records": 23251,
        "quality_status": "PASS",
        "generation_seconds": 0.2,
        "validation_seconds": 0.1,
        "elapsed_seconds": 0.3,
        "cpu_seconds": 0.29,
        "generation_records_per_second": 116255,
        "end_to_end_records_per_second": 77503,
        "peak_memory_mib": 120,
        "export_seconds": None,
    }


def test_valid_configuration(config):
    validate_benchmark_config(config)


def test_non_synthetic_rejected(config):
    config["synthetic_only"] = False

    with pytest.raises(ValueError, match="synthetic"):
        validate_benchmark_config(config)


@pytest.mark.parametrize("value", [0, 6, True, 2.5])
def test_invalid_repetitions(config, value):
    config["repetitions"] = value

    with pytest.raises(ValueError, match="repetitions"):
        validate_benchmark_config(config)


def test_invalid_profiles(config):
    config["profiles"].append("unknown")

    with pytest.raises(ValueError, match="profiles"):
        validate_benchmark_config(config)


def test_quality_gate_required(config):
    config["safety"]["require_quality_pass"] = False

    with pytest.raises(ValueError, match="Quality"):
        validate_benchmark_config(config)


def test_cloud_upload_blocked(config):
    config["safety"]["upload_to_databricks"] = True

    with pytest.raises(ValueError, match="uploads"):
        validate_benchmark_config(config)


def test_large_profile_policy(config):
    config["safety"]["run_large_profiles_explicitly"] = False

    with pytest.raises(ValueError, match="explicit"):
        validate_benchmark_config(config)


def test_invalid_report_directory(config):
    config["report_directory"] = "/tmp/other"

    with pytest.raises(ValueError, match="directory"):
        validate_benchmark_config(config)


def test_resource_check_passes(monkeypatch):
    monkeypatch.setattr(
        "benchmarks.resources.physical_memory_gib",
        lambda: 32.0,
    )

    report = validate_resources("development")

    assert report["status"] == "PASS"


def test_insufficient_ram_blocked(monkeypatch):
    monkeypatch.setattr(
        "benchmarks.resources.physical_memory_gib",
        lambda: 8.0,
    )

    with pytest.raises(RuntimeError, match="RAM"):
        validate_resources("scale")


def test_large_export_memory_guard(monkeypatch):
    monkeypatch.setattr(
        "benchmarks.resources.physical_memory_gib",
        lambda: 16.0,
    )

    with pytest.raises(RuntimeError, match="RAM"):
        validate_resources("scale", include_export=True)


def test_unknown_profile():
    with pytest.raises(ValueError, match="profile"):
        validate_resources("unknown")


def test_insufficient_disk(monkeypatch):
    from collections import namedtuple

    Usage = namedtuple("Usage", "total used free")

    monkeypatch.setattr(
        "benchmarks.resources.physical_memory_gib",
        lambda: 32.0,
    )

    monkeypatch.setattr(
        "benchmarks.resources.shutil.disk_usage",
        lambda _: Usage(100, 99, 1),
    )

    with pytest.raises(RuntimeError, match="disk"):
        validate_resources("development")


def test_summary_record_count(run):
    summary = summarise_runs([run])

    assert summary["total_records"] == 23251


def test_summary_median(run):
    second = deepcopy(run)
    second["generation_seconds"] = 0.4

    summary = summarise_runs([run, second])

    assert summary["median_generation_seconds"] == 0.3


def test_summary_maximum(run):
    second = deepcopy(run)
    second["peak_memory_mib"] = 150

    summary = summarise_runs([run, second])

    assert summary["max_peak_memory_mib"] == 150


def test_summary_failed_quality(run):
    second = deepcopy(run)
    second["quality_status"] = "FAIL"

    summary = summarise_runs([run, second])

    assert summary["quality_status"] == "FAIL"


def test_summary_without_export(run):
    summary = summarise_runs([run])

    assert "median_export_seconds" not in summary


def test_empty_summary_rejected():
    with pytest.raises(ValueError, match="No benchmark"):
        summarise_runs([])


def test_peak_memory_positive():
    assert peak_memory_mib() > 0
