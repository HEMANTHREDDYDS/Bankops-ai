"""Tests for synthetic customer CDC generation."""

from collections import Counter
from datetime import timedelta

import pytest

from data_generator.context import GenerationContext
from data_generator.generators.customer_changes import (
    generate_customer_changes,
    validate_cdc_settings,
)
from data_generator.generators.customers import generate_customers
from data_generator.quality.cdc_replay import replay_customer_changes
from models.banking import CustomerChange


@pytest.fixture(scope="module")
def dataset():
    context = GenerationContext()
    customers = generate_customers(context)
    events = generate_customer_changes(context, customers)
    return customers, events


def test_events_exist(dataset):
    assert dataset[1]


def test_event_models(dataset):
    assert all(isinstance(event, CustomerChange) for event in dataset[1])


def test_unique_event_ids(dataset):
    events = dataset[1]

    assert len({event.event_id for event in events}) == len(events)


def test_first_event_id(dataset):
    assert dataset[1][0].event_id == "EVT00000001"


def test_contiguous_event_sequence(dataset):
    events = dataset[1]

    assert [event.event_sequence for event in events] == list(range(1, len(events) + 1))


def test_insert_count(dataset):
    assert sum(event.operation == "INSERT" for event in dataset[1]) == 50


def test_all_operations_exist(dataset):
    assert {event.operation for event in dataset[1]} == {"INSERT", "UPDATE", "DELETE"}


def test_insert_snapshots(dataset):
    assert all(
        event.before is None and event.after is not None
        for event in dataset[1]
        if event.operation == "INSERT"
    )


def test_update_snapshots(dataset):
    assert all(
        event.before is not None and event.after is not None
        for event in dataset[1]
        if event.operation == "UPDATE"
    )


def test_delete_snapshots(dataset):
    assert all(
        event.before is not None and event.after is None
        for event in dataset[1]
        if event.operation == "DELETE"
    )


def test_business_key_consistency(dataset):
    for event in dataset[1]:
        for snapshot in (event.before, event.after):
            if snapshot is not None:
                assert snapshot.customer_id == event.customer_id


def test_event_timestamp_order(dataset):
    timestamps = [event.event_timestamp for event in dataset[1]]

    assert timestamps == sorted(timestamps)


def test_events_after_baseline(dataset):
    reference = GenerationContext().reference_timestamp

    assert all(event.event_timestamp > reference for event in dataset[1])


def test_simulation_window(dataset):
    reference = GenerationContext().reference_timestamp

    assert all(
        event.event_timestamp <= reference + timedelta(days=7) for event in dataset[1]
    )


def test_ingestion_delay(dataset):
    assert all(
        timedelta(seconds=1)
        <= event.ingestion_timestamp - event.event_timestamp
        <= timedelta(seconds=300)
        for event in dataset[1]
    )


def test_new_customer_ids(dataset):
    customers, events = dataset

    original_ids = {customer.customer_id for customer in customers}

    assert all(
        event.customer_id not in original_ids
        for event in events
        if event.operation == "INSERT"
    )


def test_updates_change_risk(dataset):
    assert all(
        event.before.risk_rating != event.after.risk_rating
        for event in dataset[1]
        if event.operation == "UPDATE"
    )


def test_replay_customer_count(dataset):
    customers, events = dataset

    operations = Counter(event.operation for event in events)

    current = replay_customer_changes(customers, events)

    assert len(current) == (
        len(customers) + operations["INSERT"] - operations["DELETE"]
    )


def test_reproducibility(dataset):
    customers = dataset[0]

    assert generate_customer_changes(
        GenerationContext(), customers
    ) == generate_customer_changes(GenerationContext(), customers)


def test_disabled_cdc(dataset):
    context = GenerationContext()
    context.config["cdc"]["enabled"] = False

    assert generate_customer_changes(context, dataset[0]) == []


def test_zero_update_probability(dataset):
    context = GenerationContext()
    context.config["cdc"]["update_probability"] = 0

    events = generate_customer_changes(context, dataset[0])

    assert all(event.operation != "UPDATE" for event in events)


def test_zero_delete_probability(dataset):
    context = GenerationContext()
    context.config["cdc"]["delete_probability"] = 0

    events = generate_customer_changes(context, dataset[0])

    assert all(event.operation != "DELETE" for event in events)


def test_duplicate_customer_ids(dataset):
    customers = dataset[0]

    with pytest.raises(ValueError):
        generate_customer_changes(
            GenerationContext(),
            customers + [customers[0]],
        )


def test_baseline_not_modified(dataset):
    customers = dataset[0]

    before = [customer.model_dump() for customer in customers]

    generate_customer_changes(GenerationContext(), customers)

    assert before == [customer.model_dump() for customer in customers]


@pytest.mark.parametrize("probability", [-0.1, 1.1, True])
def test_invalid_probability(probability):
    settings = GenerationContext().config["cdc"]
    settings["update_probability"] = probability

    with pytest.raises(ValueError):
        validate_cdc_settings(settings)


def test_invalid_simulation_window():
    settings = GenerationContext().config["cdc"]
    settings["simulation_days"] = 0

    with pytest.raises(ValueError):
        validate_cdc_settings(settings)


def test_invalid_insert_count():
    settings = GenerationContext().config["cdc"]
    settings["insert_count"] = -1

    with pytest.raises(ValueError):
        validate_cdc_settings(settings)


def test_invalid_ingestion_delay():
    settings = GenerationContext().config["cdc"]
    settings["maximum_ingestion_delay_seconds"] = -1

    with pytest.raises(ValueError):
        validate_cdc_settings(settings)
