"""Metadata-driven banking referential integrity validation."""

from collections import Counter

from validation.validate_contracts import load_contract


def validate_primary_keys(
    datasets: dict,
    contract: dict,
) -> list[dict]:
    """Detect missing and duplicate primary keys."""
    issues = []

    for entity, definition in contract["entities"].items():
        records = datasets.get(entity, [])
        primary_key = definition["primary_key"]

        counts = Counter(record.get(primary_key) for record in records)

        for value, count in counts.items():
            if value is None or value == "":
                issues.append(
                    {
                        "entity": entity,
                        "rule": "MISSING_PRIMARY_KEY",
                        "field": primary_key,
                        "value": value,
                        "count": count,
                    }
                )

            elif count > 1:
                issues.append(
                    {
                        "entity": entity,
                        "rule": "DUPLICATE_PRIMARY_KEY",
                        "field": primary_key,
                        "value": value,
                        "count": count,
                    }
                )

    return issues


def validate_foreign_keys(
    datasets: dict,
    contract: dict,
) -> list[dict]:
    """Detect orphan records using configured relationships."""
    issues = []
    entities = contract["entities"]

    key_indexes = {
        entity: {
            record.get(definition["primary_key"])
            for record in datasets.get(entity, [])
            if record.get(definition["primary_key"]) not in (None, "")
        }
        for entity, definition in entities.items()
    }

    for entity, definition in entities.items():
        records = datasets.get(entity, [])
        primary_key = definition["primary_key"]

        for field, reference in definition.get("foreign_keys", {}).items():
            target_entity, target_field = reference.split(".")

            if target_entity not in datasets and records:
                issues.append(
                    {
                        "entity": entity,
                        "rule": "MISSING_REFERENCE_DATASET",
                        "reference": reference,
                    }
                )
                continue

            valid_keys = key_indexes[target_entity]

            for record in records:
                value = record.get(field)

                if value not in valid_keys:
                    issues.append(
                        {
                            "entity": entity,
                            "rule": "ORPHAN_FOREIGN_KEY",
                            "record_id": record.get(primary_key),
                            "field": field,
                            "value": value,
                            "reference": (f"{target_entity}.{target_field}"),
                        }
                    )

    return issues


def validate_integrity(
    datasets: dict,
    contract: dict | None = None,
) -> dict:
    """Run primary and foreign key integrity checks."""
    if contract is None:
        contract = load_contract()

    issues = [
        *validate_primary_keys(datasets, contract),
        *validate_foreign_keys(datasets, contract),
    ]

    return {
        "status": "PASS" if not issues else "FAIL",
        "total_records": sum(len(records) for records in datasets.values()),
        "total_issues": len(issues),
        "issues": issues,
    }
