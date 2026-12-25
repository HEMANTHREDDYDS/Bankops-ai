"""Unified banking dataset quality validation."""

from pydantic import ValidationError

from data_generator.config import get_record_counts
from data_generator.quality.cdc_replay import (
    replay_customer_changes,
)
from data_generator.quality.settlement_monitor import (
    monitor_settlements,
)
from data_generator.quality.transaction_balances import (
    reconcile_transaction_balances,
)
from models.banking import MODEL_REGISTRY
from validation.business_rules import (
    validate_account,
    validate_card_payment,
    validate_customer,
    validate_loan,
    validate_transaction,
)
from validation.reconciliation import reconcile_settlements
from validation.referential_integrity import validate_integrity

BUSINESS_VALIDATORS = {
    "customers": validate_customer,
    "accounts": validate_account,
    "transactions": validate_transaction,
    "card_payments": validate_card_payment,
    "loans": validate_loan,
}


def validate_dataset(result: dict) -> dict:
    """Run quality checks against a generated dataset."""

    from datetime import datetime

    datasets = result["datasets"]
    config = result["config"]

    checks = []
    issues = []
    validated = {}

    def add_check(name, passed, details=None):
        checks.append(
            {
                "check": name,
                "status": "PASS" if passed else "FAIL",
                "details": details or {},
            }
        )

    expected_entities = set(MODEL_REGISTRY)
    actual_entities = set(datasets)

    add_check(
        "entity_coverage",
        actual_entities == expected_entities,
        {
            "missing": sorted(expected_entities - actual_entities),
            "unexpected": sorted(actual_entities - expected_entities),
        },
    )

    expected_counts = get_record_counts(config)

    count_mismatches = []

    for entity, expected in expected_counts.items():
        actual = len(datasets.get(entity, []))

        if actual != expected:
            count_mismatches.append(
                {
                    "entity": entity,
                    "expected": expected,
                    "actual": actual,
                }
            )

    add_check(
        "record_counts",
        not count_mismatches,
        {"mismatches": count_mismatches},
    )

    schema_errors = 0

    for entity, records in datasets.items():
        if entity not in MODEL_REGISTRY:
            continue

        model = MODEL_REGISTRY[entity]
        validated[entity] = []

        for index, record in enumerate(records):
            payload = record.model_dump() if hasattr(record, "model_dump") else record

            try:
                validated[entity].append(model.model_validate(payload))

            except ValidationError as error:
                schema_errors += 1

                issues.append(
                    {
                        "entity": entity,
                        "record_index": index,
                        "issue_code": "SCHEMA_VALIDATION_FAILED",
                        "details": error.errors(
                            include_input=False,
                            include_context=False,
                            include_url=False,
                        ),
                    }
                )

    add_check(
        "schema_and_required_fields",
        schema_errors == 0,
        {"errors": schema_errors},
    )

    records = {
        entity: [record.model_dump(mode="json") for record in values]
        for entity, values in validated.items()
    }

    integrity = validate_integrity(records)

    issues.extend(integrity["issues"])

    add_check(
        "referential_integrity_and_uniqueness",
        integrity["status"] == "PASS",
        {"issues": integrity["total_issues"]},
    )

    business_errors = 0

    for entity, validator in BUSINESS_VALIDATORS.items():
        for index, record in enumerate(validated.get(entity, [])):
            violations = validator(record)

            for violation in violations:
                business_errors += 1

                issues.append(
                    {
                        "entity": entity,
                        "record_index": index,
                        "issue_code": violation,
                    }
                )

    add_check(
        "banking_business_rules",
        business_errors == 0,
        {"issues": business_errors},
    )

    reconciliation = reconcile_settlements(
        records.get("card_payments", []),
        records.get("settlements", []),
    )

    issues.extend(reconciliation["issues"])

    add_check(
        "settlement_financial_reconciliation",
        reconciliation["status"] == "PASS",
        {"issues": len(reconciliation["issues"])},
    )

    transaction_reconciliation = reconcile_transaction_balances(
        validated.get("accounts", []),
        validated.get("transactions", []),
    )

    issues.extend(transaction_reconciliation["issues"])

    add_check(
        "transaction_balance_reconciliation",
        transaction_reconciliation["status"] == "PASS",
        {
            "difference_pence": transaction_reconciliation["difference_pence"],
            "negative_balance_accounts": (
                transaction_reconciliation["negative_balance_accounts"]
            ),
            "issues": transaction_reconciliation["total_issues"],
        },
    )

    invalid_loan_balances = [
        loan.loan_id
        for loan in validated.get("loans", [])
        if loan.outstanding_balance_pence > loan.principal_pence
    ]

    add_check(
        "loan_balance_consistency",
        not invalid_loan_balances,
        {"invalid_loans": invalid_loan_balances},
    )

    payment_index = {
        payment.payment_id: payment for payment in validated.get("card_payments", [])
    }

    invalid_settlement_times = []

    for settlement in validated.get("settlements", []):
        payment = payment_index.get(settlement.payment_id)

        if (
            payment is not None
            and settlement.settlement_timestamp < payment.payment_timestamp
        ):
            invalid_settlement_times.append(settlement.settlement_id)

    add_check(
        "settlement_temporal_consistency",
        not invalid_settlement_times,
        {"invalid_settlements": invalid_settlement_times},
    )

    current_customer_count = None

    try:
        current = replay_customer_changes(
            validated.get("customers", []),
            validated.get("customer_changes", []),
        )

        current_customer_count = len(current)

        add_check(
            "cdc_replay_consistency",
            True,
            {
                "current_customers": current_customer_count,
            },
        )

    except ValueError as error:
        add_check(
            "cdc_replay_consistency",
            False,
            {"error": str(error)},
        )

        issues.append(
            {
                "entity": "customer_changes",
                "issue_code": "CDC_REPLAY_FAILED",
                "details": str(error),
            }
        )

    reference = datetime.fromisoformat(result["metadata"]["reference_timestamp"])

    operational = monitor_settlements(
        validated.get("card_payments", []),
        validated.get("settlements", []),
        reference,
        sla_hours=config["settlements"]["maximum_delay_hours"],
    )

    passed = sum(check["status"] == "PASS" for check in checks)

    failed = len(checks) - passed

    return {
        "status": "PASS" if failed == 0 else "FAIL",
        "quality_score": round(passed / len(checks) * 100, 2),
        "total_checks": len(checks),
        "passed_checks": passed,
        "failed_checks": failed,
        "total_records": sum(len(values) for values in datasets.values()),
        "validated_records": sum(len(values) for values in validated.values()),
        "current_customer_count": current_customer_count,
        "checks": checks,
        "issues": issues,
        "operational_monitoring": operational,
    }
