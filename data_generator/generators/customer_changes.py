"""Generate reproducible customer CDC events."""

from datetime import timedelta
from math import isfinite

from data_generator.context import GenerationContext
from data_generator.generators.customers import generate_customers
from models.banking import Customer, CustomerChange
from validation.business_rules import validate_customer


def validate_cdc_settings(settings: dict) -> None:
    """Validate CDC generation configuration."""

    if type(settings["enabled"]) is not bool:
        raise ValueError("Invalid CDC enabled setting")

    for name in (
        "update_probability",
        "delete_probability",
    ):
        probability = settings[name]

        if (
            type(probability) not in (int, float)
            or not isfinite(probability)
            or not 0 <= probability <= 1
        ):
            raise ValueError(f"Invalid CDC probability: {name}")

    if type(settings["insert_count"]) is not int or settings["insert_count"] < 0:
        raise ValueError("Invalid CDC insert count")

    if type(settings["simulation_days"]) is not int or settings["simulation_days"] <= 0:
        raise ValueError("Invalid CDC simulation window")

    minimum = settings["minimum_ingestion_delay_seconds"]
    maximum = settings["maximum_ingestion_delay_seconds"]

    if (
        type(minimum) is not int
        or type(maximum) is not int
        or not 0 <= minimum <= maximum
    ):
        raise ValueError("Invalid CDC ingestion delay")


def generate_customer_changes(
    context: GenerationContext,
    customers: list[Customer],
) -> list[CustomerChange]:
    """Generate ordered customer change events."""

    settings = context.config["cdc"]
    validate_cdc_settings(settings)

    if not settings["enabled"]:
        return []

    state = {
        customer.customer_id: customer.model_copy(deep=True) for customer in customers
    }

    if len(state) != len(customers):
        raise ValueError("Duplicate customer identifiers")

    if any(customer.updated_at > context.reference_timestamp for customer in customers):
        raise ValueError("Customer snapshot exceeds reference time")

    start = context.reference_timestamp + timedelta(seconds=1)

    end = context.reference_timestamp + timedelta(days=settings["simulation_days"])

    minimum_delay = settings["minimum_ingestion_delay_seconds"]

    maximum_delay = settings["maximum_ingestion_delay_seconds"]

    planned = []

    next_customer_id = 1

    if settings["insert_count"]:
        new_customers = generate_customers(
            context,
            count=settings["insert_count"],
        )

        for customer in new_customers:
            customer_id = context.make_id("CUS", next_customer_id)

            while customer_id in state:
                next_customer_id += 1

                customer_id = context.make_id("CUS", next_customer_id)

            next_customer_id += 1

            timestamp = context.random_timestamp(
                start=start,
                end=end,
            )

            payload = customer.model_dump()

            payload.update(
                {
                    "customer_id": customer_id,
                    "email": (f"{customer_id.lower()}@example.com"),
                    "created_at": timestamp,
                    "updated_at": timestamp,
                }
            )

            inserted = Customer.model_validate(payload)

            if validate_customer(inserted):
                raise ValueError("Invalid inserted customer")

            planned.append(
                (
                    timestamp,
                    "INSERT",
                    customer_id,
                    None,
                    inserted,
                )
            )

    for customer in customers:
        if context.random.random() < settings["update_probability"]:
            timestamp = context.random_timestamp(
                start=start,
                end=end,
            )

            alternatives = [
                risk
                for risk in ("LOW", "MEDIUM", "HIGH")
                if risk != customer.risk_rating
            ]

            payload = customer.model_dump()

            payload.update(
                {
                    "risk_rating": context.random.choice(alternatives),
                    "updated_at": timestamp,
                }
            )

            updated = Customer.model_validate(payload)

            if validate_customer(updated):
                raise ValueError("Invalid updated customer")

            planned.append(
                (
                    timestamp,
                    "UPDATE",
                    customer.customer_id,
                    customer.model_copy(deep=True),
                    updated,
                )
            )

        if context.random.random() < settings["delete_probability"]:
            timestamp = context.random_timestamp(
                start=start,
                end=end,
            )

            planned.append(
                (
                    timestamp,
                    "DELETE",
                    customer.customer_id,
                    None,
                    None,
                )
            )

    planned.sort(key=lambda item: item[0])

    events = []

    for timestamp, operation, customer_id, _, after in planned:
        before = state.get(customer_id)

        if operation != "INSERT" and before is None:
            continue

        if operation == "INSERT" and before is not None:
            raise ValueError("Duplicate CDC insertion")

        sequence = len(events) + 1

        event = CustomerChange(
            event_id=context.make_id("EVT", sequence),
            customer_id=customer_id,
            operation=operation,
            event_sequence=sequence,
            before=(before.model_copy(deep=True) if before is not None else None),
            after=(after.model_copy(deep=True) if after is not None else None),
            event_timestamp=timestamp,
            ingestion_timestamp=(
                timestamp
                + timedelta(
                    seconds=context.random.randint(
                        minimum_delay,
                        maximum_delay,
                    )
                )
            ),
        )

        events.append(event)

        if operation == "DELETE":
            del state[customer_id]
        else:
            state[customer_id] = after

    return events
