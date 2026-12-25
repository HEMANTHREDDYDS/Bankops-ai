"""Reproducible random context for banking generators."""

import random
from datetime import datetime, timedelta
from typing import Any

import numpy as np
from faker import Faker

from data_generator.config import load_generator_config


class GenerationContext:
    """Central context for deterministic data generation."""

    def __init__(
        self,
        config: dict[str, Any] | None = None,
    ) -> None:

        self.config = config if config is not None else load_generator_config()

        settings = self.config["generation"]

        self.seed = settings["seed"]
        self.currency = settings["currency"]

        self.random = random.Random(self.seed)

        self.numpy = np.random.default_rng(self.seed)

        self.faker = Faker(settings["locale"])
        self.faker.seed_instance(self.seed)

        self.reference_timestamp = datetime.fromisoformat(
            settings["reference_timestamp"]
        )

        self.history_start = self.reference_timestamp - timedelta(
            days=settings["history_days"]
        )

    def weighted_choice(
        self,
        distribution_name: str,
    ) -> str:
        """Sample a category using configured probabilities."""

        distribution = self.config["distributions"][distribution_name]

        return self.random.choices(
            population=list(distribution),
            weights=list(distribution.values()),
            k=1,
        )[0]

    def random_timestamp(
        self,
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> datetime:
        """Generate a UTC timestamp within a supplied range."""

        start = start if start is not None else self.history_start

        end = end if end is not None else self.reference_timestamp

        if start.utcoffset() != timedelta(0):
            raise ValueError("Start timestamp must use UTC")

        if end.utcoffset() != timedelta(0):
            raise ValueError("End timestamp must use UTC")

        if start > end:
            raise ValueError("Invalid timestamp range")

        duration = (end - start).total_seconds()

        offset = self.random.randint(0, int(duration))

        return start + timedelta(seconds=offset)

    def random_money(
        self,
        median_pence: int,
        sigma: float = 1.0,
        minimum: int = 1,
        maximum: int = 100_000_000,
    ) -> int:
        """Generate skewed monetary values in integer pence."""

        if median_pence <= 0:
            raise ValueError("Median must be positive")

        if not np.isfinite(sigma) or sigma < 0:
            raise ValueError("Invalid sigma")

        if not 1 <= minimum <= maximum <= 2**63 - 1:
            raise ValueError("Invalid monetary boundaries")

        value = self.numpy.lognormal(
            mean=np.log(median_pence),
            sigma=sigma,
        )

        bounded = np.clip(value, minimum, maximum)

        return min(maximum, max(minimum, round(bounded)))

    @staticmethod
    def make_id(
        prefix: str,
        sequence: int,
        width: int = 8,
    ) -> str:
        """Generate deterministic banking identifiers."""

        if sequence <= 0:
            raise ValueError("Sequence must be positive")

        return f"{prefix}{sequence:0{width}d}"
