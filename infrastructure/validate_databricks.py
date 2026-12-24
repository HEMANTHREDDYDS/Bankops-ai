"""Validate BankOps AI infrastructure against its configuration."""

import json
from datetime import UTC, datetime
from pathlib import Path

from databricks.sdk.errors import NotFound
from databricks.sdk.service.catalog import VolumeType

from infrastructure.provision_databricks import (
    load_infrastructure_config,
)
from integrations.databricks_client import get_workspace_client

REPORT_PATH = (
    Path(__file__).resolve().parents[1] / "reports" / "infrastructure_validation.json"
)


def validate_infrastructure(client, config: dict) -> dict:
    """Compare configured resources with actual infrastructure."""

    results = []

    def inspect_resource(
        name,
        resource_type,
        getter,
        expected_comment,
    ):
        result = {
            "resource": name,
            "resource_type": resource_type,
            "status": "HEALTHY",
            "issues": [],
        }

        try:
            resource = getter(name)
        except NotFound:
            result["status"] = "MISSING"
            result["issues"].append("Resource does not exist")
            results.append(result)
            return

        if resource.comment != expected_comment:
            result["issues"].append("Comment mismatch")

        if resource_type == "volume" and resource.volume_type != VolumeType.MANAGED:
            result["issues"].append("Expected managed volume")

        if result["issues"]:
            result["status"] = "DRIFT"

        results.append(result)

    catalog = config["catalog"]["name"]

    inspect_resource(
        catalog,
        "catalog",
        client.catalogs.get,
        config["catalog"]["comment"],
    )

    for schema, details in config["schemas"].items():
        full_schema = f"{catalog}.{schema}"

        inspect_resource(
            full_schema,
            "schema",
            client.schemas.get,
            details["comment"],
        )

        for volume, comment in details.get("volumes", {}).items():
            inspect_resource(
                f"{full_schema}.{volume}",
                "volume",
                client.volumes.read,
                comment,
            )

    return {
        "project": "BankOps AI",
        "timestamp": datetime.now(UTC).isoformat(),
        "total_resources": len(results),
        "healthy": sum(item["status"] == "HEALTHY" for item in results),
        "missing": sum(item["status"] == "MISSING" for item in results),
        "drift": sum(item["status"] == "DRIFT" for item in results),
        "resources": results,
    }


def main() -> None:
    """Run validation and save a machine-readable report."""

    config = load_infrastructure_config()
    client = get_workspace_client()

    report = validate_infrastructure(client, config)

    print("=" * 60)
    print("BANKOPS AI - INFRASTRUCTURE VALIDATION")
    print("=" * 60)

    for resource in report["resources"]:
        print(f"[{resource['status']}] {resource['resource']}")

        for issue in resource["issues"]:
            print(f"  - {issue}")

    print("\nVALIDATION SUMMARY")
    print(f"Total resources: {report['total_resources']}")
    print(f"Healthy: {report['healthy']}")
    print(f"Missing: {report['missing']}")
    print(f"Drift: {report['drift']}")

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)

    REPORT_PATH.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    print(f"\nReport saved: {REPORT_PATH}")

    if report["missing"] or report["drift"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
