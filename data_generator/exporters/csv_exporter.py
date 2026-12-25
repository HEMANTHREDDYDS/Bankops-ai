"""Export structured banking records as CSV."""

import csv
from pathlib import Path


def export_csv(
    records: list,
    path: Path,
    fieldnames: list[str],
) -> int:
    """Write records using a deterministic column order."""

    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open(
        "x",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames,
            extrasaction="raise",
            lineterminator="\n",
        )

        writer.writeheader()

        for record in records:
            payload = record.model_dump(mode="json")
            writer.writerow(payload)

    return len(records)
