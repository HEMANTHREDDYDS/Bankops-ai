"""Validate source metadata against banking data contracts."""

from configs.loader import load_sources_config
from validation.validate_contracts import load_contract


def validate_source_contracts(
    sources: list[dict] | None = None,
    contract: dict | None = None,
) -> list[str]:
    """Check consistency between ingestion and entity metadata."""

    if sources is None:
        sources = load_sources_config()

    if contract is None:
        contract = load_contract()

    entities = contract["entities"]
    errors = []

    for source in sources:
        name = source["name"]

        if name not in entities:
            errors.append(f"{name}: missing entity contract")
            continue

        definition = entities[name]
        fields = definition["fields"]

        if source["primary_key"] != [definition["primary_key"]]:
            errors.append(f"{name}: primary key mismatch")

        if source["format"] != definition["format"]:
            errors.append(f"{name}: source format mismatch")

        if source["target_table"] != f"bronze.{name}":
            errors.append(f"{name}: target table mismatch")

        for metadata_field in (
            "watermark_column",
            "event_time_column",
            "sequence_column",
        ):
            column = source.get(metadata_field)

            if column is not None and column not in fields:
                errors.append(f"{name}: invalid {metadata_field}: {column}")

        for metadata_field in (
            "watermark_column",
            "event_time_column",
        ):
            column = source.get(metadata_field)

            if column in fields and fields[column] != "timestamp":
                errors.append(f"{name}: {metadata_field} must be timestamp")

        if source["ingestion_type"] == "cdc":
            expected_key = [definition.get("business_key")]

            if source.get("business_key") != expected_key:
                errors.append(f"{name}: business key mismatch")

            if source.get("sequence_column") != definition.get("sequence_column"):
                errors.append(f"{name}: sequence column mismatch")

    return errors


def main() -> None:
    """Run source contract validation."""

    sources = load_sources_config()
    contract = load_contract()

    errors = validate_source_contracts(sources, contract)

    print("=" * 60)
    print("BANKOPS AI - SOURCE CONTRACT VALIDATION")
    print("=" * 60)

    print(f"Configured sources: {len(sources)}")
    print(f"Contract entities: {len(contract['entities'])}")
    print(f"Validation errors: {len(errors)}")

    if errors:
        for error in errors:
            print(f"[FAIL] {error}")

        raise SystemExit(1)

    for source in sources:
        print(f"[PASS] {source['name']}")

    print("[PASS] All source definitions match their contracts")


if __name__ == "__main__":
    main()
