"""Configuration for controlled synthetic data corruption."""

from math import isfinite
from pathlib import Path

import yaml

CONFIG_PATH = Path(__file__).resolve().parents[1] / "configs" / "chaos.yaml"


def load_chaos_config() -> dict:
    """Load and validate chaos configuration."""

    config = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))

    settings = config["chaos"]

    if settings["synthetic_only"] is not True:
        raise ValueError("Chaos requires synthetic data")

    if settings["preserve_baseline"] is not True:
        raise ValueError("Baseline preservation is mandatory")

    if type(settings["seed"]) is not int:
        raise ValueError("Invalid chaos seed")

    for key in (
        "default_corruption_rate",
        "maximum_corruption_rate",
    ):
        value = settings[key]

        if (
            type(value) not in (int, float)
            or not isfinite(value)
            or not 0 < value <= 0.05
        ):
            raise ValueError(f"Invalid corruption rate: {key}")

    if settings["default_corruption_rate"] > settings["maximum_corruption_rate"]:
        raise ValueError("Default corruption rate exceeds limit")

    if not config["scenarios"]:
        raise ValueError("No chaos scenarios configured")

    return config
