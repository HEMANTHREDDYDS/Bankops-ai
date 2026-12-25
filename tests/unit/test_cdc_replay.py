"""Controlled CDC replay failure experiments."""

from datetime import timedelta

import pytest

from data_generator.context import GenerationContext
from data_generator.generators.customer_changes import (
    generate_customer_changes,
)
from data_generator.generators.customers import generate_customers
from data_generator.quality.cdc_replay import replay_customer_changes


@pytest.fixture(scope="module")
def dataset():
    context = GenerationContext()
    customers = generate_customers(context)
    events = generate_customer_changes(context, customers)
    return customers, events


def test_successful_replay(dataset):
    customers, events = dataset

    assert replay_customer_changes(customers, events)


def test_empty_event_stream(dataset):
    customers = dataset[0]

    result = replay_customer_changes(customers, [])

    assert result == {customer.customer_id: customer for customer in customers}


def test_duplicate_event(dataset):
    customers, events = dataset

    with pytest.raises(ValueError):
        replay_customer_changes(
            customers,
            [events[0], events[0]],
        )


def test_reversed_event_order(dataset):
    customers, events = dataset

    with pytest.raises(ValueError):
        replay_customer_changes(
            customers,
            list(reversed(events)),
        )


def test_invalid_sequence(dataset):
    customers, events = dataset

    invalid = events[0].model_copy(update={"event_sequence": 0})

    with pytest.raises(ValueError):
        replay_customer_changes(customers, [invalid])


def test_invalid_before_snapshot(dataset):
    customers, events = dataset

    event = next(event for event in events if event.operation == "UPDATE")

    before = event.before.model_copy(update={"first_name": "Corrupted"})

    invalid = event.model_copy(update={"before": before})

    with pytest.raises(ValueError):
        replay_customer_changes(customers, [invalid])


def test_missing_customer(dataset):
    event = next(event for event in dataset[1] if event.operation == "UPDATE")

    with pytest.raises(ValueError):
        replay_customer_changes([], [event])


def test_invalid_ingestion_timestamp(dataset):
    customers, events = dataset

    invalid = events[0].model_copy(
        update={
            "ingestion_timestamp": (events[0].event_timestamp - timedelta(seconds=1))
        }
    )

    with pytest.raises(ValueError):
        replay_customer_changes(customers, [invalid])


def test_duplicate_customer_insert(dataset):
    customers, events = dataset

    event = next(event for event in events if event.operation == "INSERT")

    with pytest.raises(ValueError):
        replay_customer_changes(
            customers + [event.after],
            [event],
        )


def test_duplicate_baseline(dataset):
    customers = dataset[0]

    with pytest.raises(ValueError):
        replay_customer_changes(
            customers + [customers[0]],
            [],
        )


def test_deleted_customers_removed(dataset):
    customers, events = dataset

    current = replay_customer_changes(customers, events)

    assert all(
        event.customer_id not in current
        for event in events
        if event.operation == "DELETE"
    )


def test_inserted_customers_present(dataset):
    customers, events = dataset

    current = replay_customer_changes(customers, events)

    assert all(
        event.customer_id in current for event in events if event.operation == "INSERT"
    )


def test_replay_does_not_modify_baseline(dataset):
    customers, events = dataset

    before = [customer.model_dump() for customer in customers]

    replay_customer_changes(customers, events)

    assert before == [customer.model_dump() for customer in customers]


def test_deterministic_replay(dataset):
    customers, events = dataset

    assert replay_customer_changes(customers, events) == replay_customer_changes(
        customers, events
    )
