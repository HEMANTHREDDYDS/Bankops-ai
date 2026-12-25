"""Controlled corruption of synthetic banking datasets."""

import random
from copy import deepcopy
from datetime import timedelta
from math import isfinite

from chaos_engine.config import load_chaos_config


def inject_failure(
    baseline: dict,
    scenario_id: str,
    rate: float | None = None,
) -> dict:
    """Inject one failure scenario into an isolated dataset copy."""

    config = load_chaos_config()
    settings = config["chaos"]

    if not settings["enabled"]:
        raise ValueError("Chaos engine is disabled")

    if (
        baseline["metadata"]["synthetic_only"] is not True
        or baseline["config"]["generation"]["synthetic_only"] is not True
    ):
        raise ValueError("Non-synthetic dataset rejected")

    if scenario_id not in config["scenarios"]:
        raise ValueError(f"Unknown scenario: {scenario_id}")

    if rate is None:
        rate = settings["default_corruption_rate"]

    if (
        type(rate) not in (int, float)
        or not isfinite(rate)
        or not 0 < rate <= settings["maximum_corruption_rate"]
    ):
        raise ValueError("Corruption rate exceeds allowed limit")

    scenario = config["scenarios"][scenario_id]
    entity = scenario["entity"]

    corrupted = deepcopy(baseline)

    records = corrupted["datasets"][entity]

    if not records:
        raise ValueError("Cannot corrupt an empty entity")

    rng = random.Random(settings["seed"] + int(scenario_id[2:]))

    count = max(1, int(len(records) * rate))

    indices = rng.sample(
        range(len(records)),
        k=min(count, len(records)),
    )

    evidence = []

    if scenario_id == "CH008":
        affected = len(records)

        del corrupted["datasets"][entity]

        evidence.append(
            {
                "operation": "REMOVE_ENTITY",
                "entity": entity,
            }
        )

    elif scenario_id == "CH013":
        if len(records) < 2:
            raise ValueError("CDC ordering requires two events")

        records[0], records[1] = records[1], records[0]

        affected = 2

        evidence.append(
            {
                "operation": "SWAP_EVENTS",
                "indices": [0, 1],
            }
        )

    elif scenario_id == "CH007":
        for index in sorted(indices, reverse=True):
            records.pop(index)

        affected = len(indices)

    elif scenario_id in {"CH001", "CH012"}:
        for index in indices:
            records.append(deepcopy(records[index]))

        affected = len(indices)

    else:
        if scenario_id == "CH014":
            eligible = [
                index
                for index, record in enumerate(records)
                if record.operation == "UPDATE"
            ]

            if not eligible:
                raise ValueError("No CDC updates available")

            indices = rng.sample(
                eligible,
                k=min(count, len(eligible)),
            )

        if scenario_id == "CH011":
            eligible = [
                index
                for index, record in enumerate(records)
                if record.status != "CLOSED"
            ]

            if not eligible:
                raise ValueError("No eligible loans available")

            indices = rng.sample(
                eligible,
                k=min(count, len(eligible)),
            )

        payment_index = {
            payment.payment_id: payment
            for payment in corrupted["datasets"].get("card_payments", [])
        }

        for index in indices:
            record = records[index]
            payload = record.model_dump()

            if scenario_id == "CH002":
                payload["amount_pence"] = None

            elif scenario_id == "CH003":
                payload["account_id"] = "UNKNOWN_ACCOUNT"

            elif scenario_id == "CH004":
                payload["amount_pence"] = -100

            elif scenario_id == "CH005":
                payload["currency"] = "INVALID"

            elif scenario_id == "CH006":
                payload["unexpected_field"] = "SCHEMA_DRIFT"

            elif scenario_id == "CH009":
                payload["ingestion_timestamp"] = (
                    record.transaction_timestamp - timedelta(seconds=60)
                )

            elif scenario_id == "CH010":
                payload["gross_amount_pence"] += 100
                payload["net_amount_pence"] += 100

            elif scenario_id == "CH011":
                payload["outstanding_balance_pence"] = record.principal_pence + 100

            elif scenario_id == "CH014":
                payload["before"]["first_name"] = "CORRUPTED_SNAPSHOT"

            elif scenario_id == "CH015":
                payment = payment_index[record.payment_id]

                payload["settlement_timestamp"] = payment.payment_timestamp - timedelta(
                    seconds=60
                )

            else:
                raise ValueError("Unsupported failure scenario")

            records[index] = payload

            evidence.append(
                {
                    "operation": "CORRUPT_RECORD",
                    "entity": entity,
                    "record_index": index,
                }
            )

        affected = len(indices)

    return {
        "dataset": corrupted,
        "manifest": {
            "scenario_id": scenario_id,
            "scenario_name": scenario["name"],
            "entity": entity,
            "severity": scenario["severity"],
            "expected_check": scenario["expected_check"],
            "requested_rate": rate,
            "affected_records": affected,
            "baseline_entity_count": len(baseline["datasets"][entity]),
            "synthetic_only": True,
            "evidence": evidence,
        },
    }
