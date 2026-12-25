"""Tests for synthetic branch reference data."""

import pytest

from data_generator.config import load_generator_config
from data_generator.context import GenerationContext
from data_generator.generators.branches import (
    UK_CITIES,
    generate_branches,
)
from models.banking import Branch
from validation.referential_integrity import validate_integrity


@pytest.fixture
def branches():
    return generate_branches(GenerationContext())


def test_default_branch_count(branches):
    assert len(branches) == 20


def test_branch_model_types(branches):
    assert all(isinstance(branch, Branch) for branch in branches)


def test_unique_branch_ids(branches):
    assert len({branch.branch_id for branch in branches}) == len(branches)


def test_branch_id_format(branches):
    assert branches[0].branch_id == "BRN00000001"


def test_branch_country(branches):
    assert all(branch.country == "United Kingdom" for branch in branches)


def test_branch_status(branches):
    assert all(branch.status == "ACTIVE" for branch in branches)


def test_valid_branch_cities(branches):
    assert all(branch.city in UK_CITIES for branch in branches)


def test_branch_creation_dates(branches):
    context = GenerationContext()

    assert all(branch.created_at <= context.history_start for branch in branches)


def test_reproducible_branches():
    first = generate_branches(GenerationContext())
    second = generate_branches(GenerationContext())

    assert first == second


def test_custom_branch_count():
    branches = generate_branches(
        GenerationContext(),
        count=5,
    )

    assert len(branches) == 5


@pytest.mark.parametrize("count", [0, -1, True])
def test_invalid_branch_count(count):
    with pytest.raises(ValueError):
        generate_branches(
            GenerationContext(),
            count=count,
        )


def test_integration_profile():
    config = load_generator_config("integration")

    branches = generate_branches(GenerationContext(config))

    assert len(branches) == 50


def test_unique_branch_names(branches):
    assert len({branch.branch_name for branch in branches}) == len(branches)


def test_branch_referential_integrity(branches):
    records = [branch.model_dump(mode="json") for branch in branches]

    report = validate_integrity({"branches": records})

    assert report["status"] == "PASS"
    assert report["total_issues"] == 0
