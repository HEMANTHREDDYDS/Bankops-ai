"""Configuration validation for performance benchmarks."""

from pathlib import Path

import yaml

CONFIG_PATH = Path(__file__).resolve().parents[1] / "configs" / "benchmark.yaml"

EXPECTED_PROFILES = {
    "development",
    "integration",
    "performance",
    "scale",
}


def validate_benchmark_config(config: dict) -> None:
    """Enforce benchmark safety policies."""

    if config["synthetic_only"] is not True:
        raise ValueError("Benchmarks must use synthetic data")

    repetitions = config["repetitions"]

    if type(repetitions) is not int or not 1 <= repetitions <= 5:
        raise ValueError("Invalid benchmark repetitions")

    profiles = config["profiles"]

    if len(profiles) != len(EXPECTED_PROFILES) or set(profiles) != EXPECTED_PROFILES:
        raise ValueError("Invalid benchmark profiles")

    safety = config["safety"]

    if safety["require_quality_pass"] is not True:
        raise ValueError("Quality gate must remain enabled")

    if safety["upload_to_databricks"] is not False:
        raise ValueError("Benchmark cloud uploads are prohibited")

    if safety["run_large_profiles_explicitly"] is not True:
        raise ValueError("Large profiles require explicit selection")

    if config["report_directory"] != "reports/benchmarks":
        raise ValueError("Unexpected benchmark report directory")


def load_benchmark_config() -> dict:
    """Load and validate benchmark configuration."""

    payload = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))

    config = payload["benchmark"]

    validate_benchmark_config(config)

    return config
