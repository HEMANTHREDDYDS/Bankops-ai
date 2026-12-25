"""Simulate banking transaction data quality failures."""

from pydantic import ValidationError

from models.banking import Transaction


def main() -> None:
    """Validate normal and corrupted banking records."""

    valid_record = {
        "transaction_id": "TXN000001",
        "account_id": "ACC000001",
        "transaction_type": "DEPOSIT",
        "direction": "CREDIT",
        "amount_pence": 125050,
        "currency": "GBP",
        "status": "SUCCESS",
        "channel": "MOBILE",
        "transaction_timestamp": "2026-12-24T10:00:00Z",
        "ingestion_timestamp": "2026-12-24T10:00:05Z",
    }

    scenarios = [
        ("Valid transaction", {}, True),
        ("Negative amount", {"amount_pence": -5000}, False),
        ("Zero amount", {"amount_pence": 0}, False),
        ("Float amount", {"amount_pence": 12.50}, False),
        ("Invalid currency", {"currency": "XYZ"}, False),
        ("Invalid status", {"status": "UNKNOWN"}, False),
        ("Incorrect direction", {"direction": "DEBIT"}, False),
        ("Empty account ID", {"account_id": ""}, False),
        (
            "Invalid timestamp",
            {"transaction_timestamp": "invalid"},
            False,
        ),
        ("Unexpected field", {"unknown_field": "test"}, False),
        ("Null amount", {"amount_pence": None}, False),
        ("Boolean amount", {"amount_pence": True}, False),
        ("String amount", {"amount_pence": "12500"}, False),
        ("Amount overflow", {"amount_pence": 2**63}, False),
        (
            "Timezone missing",
            {"transaction_timestamp": "2026-12-24T10:00:00"},
            False,
        ),
    ]

    passed = 0

    print("=" * 60)
    print("BANKOPS AI - DATA QUALITY EXPERIMENT")
    print("=" * 60)

    for name, changes, expected_valid in scenarios:
        record = {**valid_record, **changes}

        try:
            Transaction.model_validate(record)
            actual_valid = True

        except ValidationError:
            actual_valid = False

        if actual_valid == expected_valid:
            passed += 1
            print(f"[PASS] {name}")
        else:
            print(f"[FAIL] {name}")

    print("\nEXPERIMENT SUMMARY")
    print(f"Total scenarios: {len(scenarios)}")
    print(f"Passed: {passed}")
    print(f"Failed: {len(scenarios) - passed}")

    if passed != len(scenarios):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
