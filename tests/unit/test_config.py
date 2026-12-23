
import pytest

from configs.loader import (
    ConfigurationError,
    load_project_config,
    load_sources_config,
    load_yaml,
)


def test_project_config():
    config = load_project_config()

    assert config["project"]["name"] == "BankOps AI"
    assert config["project"]["synthetic_data_only"] is True


def test_databricks_catalog():
    config = load_project_config()

    assert config["databricks"]["catalog"] == "bankops"


def test_source_count():
    sources = load_sources_config()

    assert len(sources) == 7


def test_unique_source_names():
    sources = load_sources_config()

    names = [source["name"] for source in sources]

    assert len(names) == len(set(names))


def test_valid_ingestion_types():
    sources = load_sources_config()

    valid_types = {
        "batch",
        "incremental",
        "streaming",
        "cdc",
    }

    for source in sources:
        assert source["ingestion_type"] in valid_types


def test_missing_configuration(tmp_path):
    missing_file = tmp_path / "missing.yaml"

    with pytest.raises(ConfigurationError):
        load_yaml(missing_file)


def test_invalid_yaml(tmp_path):
    invalid_file = tmp_path / "invalid.yaml"

    invalid_file.write_text(
        "project: [invalid",
        encoding="utf-8",
    )

    with pytest.raises(ConfigurationError):
        load_yaml(invalid_file)


def test_empty_configuration(tmp_path):
    empty_file = tmp_path / "empty.yaml"

    empty_file.write_text("", encoding="utf-8")

    with pytest.raises(ConfigurationError):
        load_yaml(empty_file)


def test_safe_recovery_defaults():
    config = load_project_config()

    assert config["recovery"]["dry_run"] is True
    assert config["recovery"]["enabled"] is False
    assert config["recovery"]["allow_unrestricted_sql"] is False
