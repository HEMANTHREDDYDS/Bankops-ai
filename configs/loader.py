from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = PROJECT_ROOT / "configs"


class ConfigurationError(Exception):
    """Raised when project configuration is invalid."""


def load_yaml(file_path: Path) -> dict[str, Any]:
    """Load and validate a YAML configuration file."""

    if not file_path.is_file():
        raise ConfigurationError(f"Configuration file not found: {file_path}")

    try:
        with file_path.open("r", encoding="utf-8") as file:
            config = yaml.safe_load(file)

    except yaml.YAMLError as error:
        raise ConfigurationError(f"Invalid YAML configuration: {file_path}") from error

    if not isinstance(config, dict) or not config:
        raise ConfigurationError(
            f"Configuration must be a non-empty mapping: {file_path}"
        )

    return config


def load_project_config() -> dict[str, Any]:
    """Load central BankOps project settings."""

    return load_yaml(CONFIG_DIR / "project.yaml")


def load_sources_config() -> list[dict[str, Any]]:
    """Load banking source definitions."""

    config = load_yaml(CONFIG_DIR / "sources.yaml")
    sources = config.get("sources")

    if not isinstance(sources, list) or not sources:
        raise ConfigurationError("No valid banking sources configured")

    required_fields = {
        "name",
        "system",
        "format",
        "ingestion_type",
        "primary_key",
        "target_table",
    }

    valid_types = {
        "batch",
        "incremental",
        "streaming",
        "cdc",
    }

    names = set()

    for source in sources:
        if not isinstance(source, dict):
            raise ConfigurationError("Each source must be a mapping")

        missing = required_fields - source.keys()

        if missing:
            raise ConfigurationError(f"Missing source fields: {sorted(missing)}")

        name = source["name"]

        if not isinstance(name, str) or not name.strip():
            raise ConfigurationError("Invalid source name")

        if name in names:
            raise ConfigurationError(f"Duplicate source name: {name}")

        names.add(name)

        ingestion_type = source["ingestion_type"]

        if ingestion_type not in valid_types:
            raise ConfigurationError(f"Invalid ingestion type for {name}")

        primary_key = source["primary_key"]

        if (
            not isinstance(primary_key, list)
            or not primary_key
            or not all(isinstance(key, str) and key.strip() for key in primary_key)
        ):
            raise ConfigurationError(f"Invalid primary key for {name}")

        if ingestion_type == "cdc":
            business_key = source.get("business_key")
            sequence_column = source.get("sequence_column")

            if (
                not isinstance(business_key, list)
                or not business_key
                or not all(isinstance(key, str) and key.strip() for key in business_key)
            ):
                raise ConfigurationError(f"Invalid CDC business key for {name}")

            if set(primary_key) & set(business_key):
                raise ConfigurationError(
                    f"CDC event and business keys overlap for {name}"
                )

            if not isinstance(sequence_column, str) or not sequence_column.strip():
                raise ConfigurationError(f"Invalid CDC sequence column for {name}")

    return sources
