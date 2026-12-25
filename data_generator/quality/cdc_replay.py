"""Validate and replay customer CDC events."""

from models.banking import Customer, CustomerChange
from validation.business_rules import validate_customer


def replay_customer_changes(
    customers: list[Customer],
    events: list[CustomerChange],
) -> dict[str, Customer]:
    """Reconstruct customer state from ordered CDC events."""

    state = {
        customer.customer_id: customer.model_copy(deep=True) for customer in customers
    }

    if len(state) != len(customers):
        raise ValueError("Duplicate baseline customer IDs")

    event_ids = set()
    previous_sequence = 0
    previous_timestamp = None

    for event in events:
        if event.event_id in event_ids:
            raise ValueError("Duplicate CDC event ID")

        if event.event_sequence <= previous_sequence:
            raise ValueError("Invalid CDC event sequence")

        if (
            previous_timestamp is not None
            and event.event_timestamp < previous_timestamp
        ):
            raise ValueError("Invalid CDC event timestamp order")

        if event.ingestion_timestamp < event.event_timestamp:
            raise ValueError("Invalid CDC ingestion timestamp")

        current = state.get(event.customer_id)

        if current is not None and event.event_timestamp <= current.updated_at:
            raise ValueError("Stale customer change event")

        if event.operation == "INSERT":
            if current is not None:
                raise ValueError("Customer already exists")

            if event.before is not None or event.after is None:
                raise ValueError("Invalid INSERT payload")

        elif event.operation == "UPDATE":
            if current is None:
                raise ValueError("Customer does not exist")

            if event.before != current:
                raise ValueError("CDC before snapshot mismatch")

            if event.after is None:
                raise ValueError("Missing UPDATE after snapshot")

            if event.after.created_at != current.created_at:
                raise ValueError("Customer creation time changed")

        elif event.operation == "DELETE":
            if current is None:
                raise ValueError("Customer does not exist")

            if event.before != current:
                raise ValueError("CDC before snapshot mismatch")

            if event.after is not None:
                raise ValueError("Invalid DELETE payload")

        else:
            raise ValueError("Unsupported CDC operation")

        if event.operation == "DELETE":
            del state[event.customer_id]

        else:
            after = event.after

            if after.customer_id != event.customer_id:
                raise ValueError("CDC business key mismatch")

            if after.updated_at != event.event_timestamp:
                raise ValueError("CDC update timestamp mismatch")

            if (
                event.operation == "INSERT"
                and after.created_at != event.event_timestamp
            ):
                raise ValueError("CDC creation timestamp mismatch")

            if validate_customer(after):
                raise ValueError("Invalid CDC customer snapshot")

            state[event.customer_id] = after.model_copy(deep=True)

        event_ids.add(event.event_id)
        previous_sequence = event.event_sequence
        previous_timestamp = event.event_timestamp

    return state
