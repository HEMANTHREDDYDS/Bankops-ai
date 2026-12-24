"""Unit tests for BankOps infrastructure management."""

from copy import deepcopy
from unittest.mock import MagicMock

import pytest
from databricks.sdk.errors import NotFound
from databricks.sdk.service.catalog import VolumeType

from infrastructure.provision_databricks import (
    load_infrastructure_config,
    provision_infrastructure,
    resource_exists,
)
from infrastructure.validate_databricks import (
    validate_infrastructure,
)


@pytest.fixture
def config():
    """Load the BankOps infrastructure configuration."""
    return load_infrastructure_config()


@pytest.fixture
def client():
    """Create a simulated Databricks client."""
    return MagicMock()


def test_catalog_name(config):
    assert config["catalog"]["name"] == "bankops"


def test_schema_count(config):
    assert len(config["schemas"]) == 7


def test_volume_count(config):
    count = sum(len(details["volumes"]) for details in config["schemas"].values())
    assert count == 8


def test_safe_provisioning_defaults(config):
    policy = config["provisioning"]

    assert policy["dry_run"] is True
    assert policy["allow_deletion"] is False
    assert policy["allow_overwrite"] is False


def test_resource_exists():
    getter = MagicMock()

    assert resource_exists(getter, "bankops") is True


def test_missing_resource():
    getter = MagicMock(side_effect=NotFound("Resource missing"))

    assert resource_exists(getter, "bankops") is False


def test_existing_infrastructure(client, config):
    result = provision_infrastructure(
        client,
        config,
        dry_run=True,
    )

    assert result["existing"] == 16
    assert result["planned"] == 0
    assert result["created"] == 0

    client.catalogs.create.assert_not_called()
    client.schemas.create.assert_not_called()
    client.volumes.create.assert_not_called()


def test_missing_infrastructure_dry_run(client, config):
    client.catalogs.get.side_effect = NotFound("Catalog missing")

    result = provision_infrastructure(
        client,
        config,
        dry_run=True,
    )

    assert result["existing"] == 0
    assert result["planned"] == 16
    assert result["created"] == 0

    client.catalogs.create.assert_not_called()
    client.schemas.create.assert_not_called()
    client.volumes.create.assert_not_called()


def test_apply_creates_missing_resources(client, config):
    client.catalogs.get.side_effect = NotFound("Missing")
    client.schemas.get.side_effect = NotFound("Missing")
    client.volumes.read.side_effect = NotFound("Missing")

    result = provision_infrastructure(
        client,
        config,
        dry_run=False,
    )

    assert result["created"] == 16

    assert client.catalogs.create.call_count == 1
    assert client.schemas.create.call_count == 7
    assert client.volumes.create.call_count == 8


def test_unsafe_catalog_rejected(client, config):
    modified = deepcopy(config)
    modified["catalog"]["name"] = "other_catalog"

    with pytest.raises(ValueError, match="bankops"):
        provision_infrastructure(client, modified)


def test_unsafe_deletion_rejected(client, config):
    modified = deepcopy(config)
    modified["provisioning"]["allow_deletion"] = True

    with pytest.raises(ValueError, match="Unsafe"):
        provision_infrastructure(client, modified)


def test_unsafe_overwrite_rejected(client, config):
    modified = deepcopy(config)
    modified["provisioning"]["allow_overwrite"] = True

    with pytest.raises(ValueError, match="Unsafe"):
        provision_infrastructure(client, modified)


def test_validation_healthy(client, config):
    client.catalogs.get.return_value.comment = config["catalog"]["comment"]

    schemas = config["schemas"]

    client.schemas.get.side_effect = [
        MagicMock(comment=details["comment"]) for details in schemas.values()
    ]

    client.volumes.read.side_effect = [
        MagicMock(
            comment=comment,
            volume_type=VolumeType.MANAGED,
        )
        for details in schemas.values()
        for comment in details["volumes"].values()
    ]

    report = validate_infrastructure(client, config)

    assert report["total_resources"] == 16
    assert report["healthy"] == 16
    assert report["missing"] == 0
    assert report["drift"] == 0


def test_validation_detects_missing_resource(client, config):
    client.volumes.read.side_effect = NotFound("Volume missing")

    report = validate_infrastructure(client, config)

    assert report["missing"] == 8


def test_validation_detects_metadata_drift(client, config):
    client.catalogs.get.return_value.comment = "Unexpected description"

    report = validate_infrastructure(client, config)

    assert report["drift"] > 0

    catalog_result = report["resources"][0]

    assert catalog_result["status"] == "DRIFT"
    assert "Comment mismatch" in catalog_result["issues"]
