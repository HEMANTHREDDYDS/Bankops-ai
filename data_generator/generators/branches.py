"""Generate synthetic NovaBank branch reference data."""

from datetime import UTC, datetime

from data_generator.config import get_record_counts
from data_generator.context import GenerationContext
from models.banking import Branch

UK_CITIES = (
    "London",
    "Manchester",
    "Birmingham",
    "Leeds",
    "Liverpool",
    "Bristol",
    "Sheffield",
    "Newcastle",
    "Nottingham",
    "Leicester",
    "Cambridge",
    "Oxford",
    "Southampton",
    "Reading",
    "Peterborough",
    "Middlesbrough",
    "Edinburgh",
    "Glasgow",
    "Cardiff",
    "Belfast",
)


def generate_branches(
    context: GenerationContext,
    count: int | None = None,
) -> list[Branch]:
    """Generate validated branch reference records."""

    if count is None:
        count = get_record_counts(context.config)["branches"]

    if type(count) is not int or count <= 0:
        raise ValueError("Branch count must be a positive integer")

    branches = []

    earliest_creation = datetime(2010, 1, 1, tzinfo=UTC)

    latest_creation = context.history_start

    for index in range(1, count + 1):
        city = UK_CITIES[(index - 1) % len(UK_CITIES)]

        branch = Branch(
            branch_id=context.make_id("BRN", index),
            branch_name=f"NovaBank {city} {index:03d}",
            city=city,
            country="United Kingdom",
            status="ACTIVE",
            created_at=context.random_timestamp(
                start=earliest_creation,
                end=latest_creation,
            ),
        )

        branches.append(branch)

    return branches
