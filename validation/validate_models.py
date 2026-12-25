"""Validate banking models against data contracts."""

from models.banking import MODEL_REGISTRY
from validation.validate_contracts import load_contract


def validate_model_contracts() -> list[str]:
    """Detect missing models and inconsistent fields."""
    entities = load_contract()["entities"]
    errors = []

    for name in sorted(set(entities) - set(MODEL_REGISTRY)):
        errors.append(f"Missing model: {name}")

    for name in sorted(set(MODEL_REGISTRY) - set(entities)):
        errors.append(f"Unexpected model: {name}")

    for name, entity in entities.items():
        if name not in MODEL_REGISTRY:
            continue

        expected = set(entity["fields"])
        actual = set(MODEL_REGISTRY[name].model_fields)

        if expected - actual:
            errors.append(f"{name}: Missing fields {sorted(expected - actual)}")

        if actual - expected:
            errors.append(f"{name}: Extra fields {sorted(actual - expected)}")

    return errors


def main() -> None:
    """Execute model contract validation."""
    print("=" * 60)
    print("BANKOPS AI - MODEL CONTRACT VALIDATION")
    print("=" * 60)

    errors = validate_model_contracts()

    for name, model in MODEL_REGISTRY.items():
        print(f"{name:20} Fields: {len(model.model_fields)}")

    print("\nVALIDATION SUMMARY")
    print(f"Registered models: {len(MODEL_REGISTRY)}")
    print(f"Validation errors: {len(errors)}")

    if errors:
        for error in errors:
            print(f"[FAIL] {error}")

        raise SystemExit(1)

    print("[PASS] All model field names match contracts")


if __name__ == "__main__":
    main()
