"""Configuration-driven Databricks infrastructure provisioning."""

import argparse
import re
from pathlib import Path

import yaml
from databricks.sdk.errors import NotFound
from databricks.sdk.service.catalog import VolumeType

from integrations.databricks_client import get_workspace_client

CONFIG_PATH = Path(__file__).resolve().parents[1] / "configs" / "infrastructure.yaml"


def validate_name(name: str) -> None:
    """Validate infrastructure resource names."""
    if not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_]*", name):
        raise ValueError(f"Invalid resource name: {name}")


def load_infrastructure_config(
    path: Path = CONFIG_PATH,
) -> dict:
    """Load and validate infrastructure configuration."""
    with path.open(encoding="utf-8") as file:
        config = yaml.safe_load(file)

    if not isinstance(config, dict):
        raise TypeError("Infrastructure configuration is invalid")

    catalog = config["catalog"]["name"]

    validate_name(catalog)

    if catalog != "bankops":
        raise ValueError("Only the bankops catalog is permitted")

    schemas = config["schemas"]

    if not isinstance(schemas, dict) or not schemas:
        raise ValueError("Schemas must be a non-empty mapping")

    for schema, details in schemas.items():
        validate_name(schema)

        for volume in details.get("volumes", {}):
            validate_name(volume)

    policy = config["provisioning"]

    if policy.get("allow_deletion") is not False:
        raise ValueError("Deletion must remain disabled")

    if policy.get("allow_overwrite") is not False:
        raise ValueError("Overwrite must remain disabled")

    return config


def resource_exists(getter, name: str) -> bool:
    """Check resource existence without modifying it."""
    try:
        getter(name)
    except NotFound:
        return False

    return True


def provision_infrastructure(
    client,
    config: dict,
    dry_run: bool = True,
) -> dict:
    """Inspect and optionally create missing resources."""

    summary = {
        "existing": 0,
        "planned": 0,
        "created": 0,
    }

    def ensure_resource(
        name,
        exists,
        create,
    ):
        if exists:
            summary["existing"] += 1
            print(f"[EXISTS] {name}")
            return True

        if dry_run:
            summary["planned"] += 1
            print(f"[PLAN] Create {name}")
            return False

        create()
        summary["created"] += 1
        print(f"[CREATED] {name}")
        return True

    catalog = config["catalog"]["name"]

    if catalog != "bankops":
        raise ValueError("Only the bankops catalog is permitted")

    policy = config["provisioning"]

    if (
        policy.get("allow_deletion") is not False
        or policy.get("allow_overwrite") is not False
    ):
        raise ValueError("Unsafe provisioning configuration")

    catalog_ready = ensure_resource(
        catalog,
        resource_exists(client.catalogs.get, catalog),
        lambda: client.catalogs.create(
            name=catalog,
            comment=config["catalog"]["comment"],
        ),
    )

    for schema, details in config["schemas"].items():
        full_schema = f"{catalog}.{schema}"

        schema_ready = ensure_resource(
            full_schema,
            catalog_ready
            and resource_exists(
                client.schemas.get,
                full_schema,
            ),
            lambda schema=schema, details=details: client.schemas.create(
                name=schema,
                catalog_name=catalog,
                comment=details["comment"],
            ),
        )

        for volume, comment in details.get("volumes", {}).items():
            full_volume = f"{full_schema}.{volume}"

            ensure_resource(
                full_volume,
                schema_ready
                and resource_exists(
                    client.volumes.read,
                    full_volume,
                ),
                lambda schema=schema, volume=volume, comment=comment: (
                    client.volumes.create(
                        catalog_name=catalog,
                        schema_name=schema,
                        name=volume,
                        volume_type=VolumeType.MANAGED,
                        comment=comment,
                    )
                ),
            )

    return summary


def main() -> None:
    """Run infrastructure provisioning from the CLI."""

    parser = argparse.ArgumentParser(
        description="BankOps AI infrastructure provisioning"
    )

    parser.add_argument(
        "--apply",
        action="store_true",
        help="Explicitly authorize creation of missing resources",
    )

    args = parser.parse_args()

    config = load_infrastructure_config()
    dry_run = not args.apply

    print("=" * 60)
    print("BANKOPS AI - INFRASTRUCTURE PROVISIONING")
    print("=" * 60)
    print(f"Mode: {'DRY RUN' if dry_run else 'APPLY'}")
    print()

    client = get_workspace_client()

    summary = provision_infrastructure(
        client=client,
        config=config,
        dry_run=dry_run,
    )

    print("\n" + "=" * 60)
    print("PROVISIONING SUMMARY")
    print("=" * 60)

    for status, count in summary.items():
        print(f"{status.capitalize()}: {count}")

    print("=" * 60)


if __name__ == "__main__":
    main()
