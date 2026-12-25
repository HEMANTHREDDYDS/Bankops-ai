"""Validate NovaBank banking data contracts."""

from pathlib import Path

import yaml

CONTRACT_PATH = (
    Path(__file__).resolve().parents[1] / "contracts" / "banking_entities.yaml"
)

SUPPORTED_TYPES = {
    "string",
    "integer",
    "long",
    "date",
    "timestamp",
    "object",
    "boolean",
    "decimal",
}


def load_contract() -> dict:
    """Load banking entity contracts."""
    with CONTRACT_PATH.open(encoding="utf-8") as file:
        return yaml.safe_load(file)


def validate_contract(contract: dict) -> list[str]:
    """Check structural integrity of entity definitions."""
    errors = []
    entities = contract["entities"]

    for name, entity in entities.items():
        fields = entity["fields"]
        primary_key = entity["primary_key"]

        if primary_key not in fields:
            errors.append(f"{name}: Primary key is missing from fields")

        for field, data_type in fields.items():
            if data_type not in SUPPORTED_TYPES:
                errors.append(f"{name}.{field}: Unsupported type {data_type}")

        for field, reference in entity.get("foreign_keys", {}).items():
            target_entity, target_field = reference.split(".")

            if field not in fields:
                errors.append(f"{name}.{field}: Foreign key field missing")
                continue

            if target_entity not in entities:
                errors.append(f"{name}: Unknown entity {target_entity}")
                continue

            target = entities[target_entity]

            if target_field not in target["fields"]:
                errors.append(f"{name}: Invalid reference {reference}")
                continue

            if target_field != target["primary_key"]:
                errors.append(f"{name}: Reference must target primary key")

            if fields[field] != target["fields"][target_field]:
                errors.append(f"{name}.{field}: Foreign key type mismatch")

        for key in ("business_key", "sequence_column"):
            if key in entity and entity[key] not in fields:
                errors.append(f"{name}: Invalid {key}")

    return errors


def main() -> None:
    """Execute banking contract validation."""
    contract = load_contract()
    entities = contract["entities"]

    print("=" * 60)
    print("BANKOPS AI - BANKING DATA CONTRACTS")
    print("=" * 60)

    errors = validate_contract(contract)

    for name, entity in entities.items():
        print(
            f"{name:20} PK: {entity['primary_key']:20} Fields: {len(entity['fields'])}"
        )

    foreign_keys = sum(
        len(entity.get("foreign_keys", {})) for entity in entities.values()
    )

    total_fields = sum(len(entity["fields"]) for entity in entities.values())

    print("\nCONTRACT SUMMARY")
    print(f"Entities: {len(entities)}")
    print(f"Total fields: {total_fields}")
    print(f"Foreign keys: {foreign_keys}")
    print(f"Validation errors: {len(errors)}")

    if errors:
        for error in errors:
            print(f"[FAIL] {error}")

        raise SystemExit(1)

    print("\n[PASS] All banking data contracts are valid")


if __name__ == "__main__":
    main()
