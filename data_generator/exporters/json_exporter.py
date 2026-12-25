"""Export banking events using JSON Lines."""

import json
from pathlib import Path


def export_jsonl(
    records: list,
    path: Path,
) -> int:
    """Write one JSON event per line."""

    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open(
        "x",
        encoding="utf-8",
        newline="\n",
    ) as file:
        for record in records:
            payload = record.model_dump(mode="json")

            file.write(
                json.dumps(
                    payload,
                    ensure_ascii=False,
                    allow_nan=False,
                    separators=(",", ":"),
                )
                + "\n"
            )

    return len(records)
