"""Quality-gated export of synthetic banking datasets."""

import json
import shutil
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from data_generator.exporters.csv_exporter import export_csv
from data_generator.exporters.json_exporter import export_jsonl
from data_generator.exporters.manifest import (
    build_file_entry,
    verify_manifest,
)
from data_generator.quality.validate_dataset import validate_dataset
from models.banking import MODEL_REGISTRY

FILE_FORMATS = {
    "branches": "csv",
    "customers": "csv",
    "accounts": "csv",
    "transactions": "jsonl",
    "card_payments": "jsonl",
    "loans": "csv",
    "settlements": "csv",
    "customer_changes": "jsonl",
}


def export_dataset(
    result: dict,
    output_root: Path | None = None,
) -> dict:
    """Validate and publish an isolated banking batch."""

    if (
        result["metadata"]["synthetic_only"] is not True
        or result["config"]["generation"]["synthetic_only"] is not True
    ):
        raise ValueError("Only synthetic data may be exported")

    quality = validate_dataset(result)

    if quality["status"] != "PASS":
        raise ValueError("Dataset quality gate blocked export")

    metadata = result["metadata"]
    profile = metadata["profile"]

    if profile not in {
        "development",
        "integration",
        "performance",
        "scale",
    }:
        raise ValueError("Invalid export profile")

    if output_root is None:
        output_root = Path(result["config"]["output"]["directory"])

    timestamp = datetime.now(UTC)

    batch_id = f"{timestamp:%Y%m%dT%H%M%S}_{uuid4().hex[:12]}"

    parent = output_root / profile
    parent.mkdir(parents=True, exist_ok=True)

    destination = parent / batch_id
    staging = parent / f".{batch_id}.staging"

    if destination.exists():
        raise FileExistsError("Batch already exists")

    staging.mkdir(exist_ok=False)

    try:
        entries = []

        for entity, file_format in FILE_FORMATS.items():
            records = result["datasets"][entity]

            path = staging / entity / f"{entity}.{file_format}"

            if file_format == "csv":
                count = export_csv(
                    records,
                    path,
                    list(MODEL_REGISTRY[entity].model_fields),
                )
            else:
                count = export_jsonl(records, path)

            entries.append(
                build_file_entry(
                    entity,
                    path,
                    staging,
                    file_format,
                    count,
                )
            )

        manifest = {
            "manifest_version": "1.0.0",
            "project": "BankOps AI",
            "batch_id": batch_id,
            "profile": profile,
            "synthetic_only": True,
            "seed": metadata["seed"],
            "reference_timestamp": metadata["reference_timestamp"],
            "created_at": timestamp.isoformat(),
            "quality_status": quality["status"],
            "quality_score": quality["quality_score"],
            "total_records": quality["total_records"],
            "total_files": len(entries),
            "total_bytes": sum(entry["size_bytes"] for entry in entries),
            "files": entries,
        }

        verification = verify_manifest(staging, manifest)

        if verification["status"] != "PASS":
            raise ValueError("Export integrity verification failed")

        (staging / "manifest.json").write_text(
            json.dumps(manifest, indent=2),
            encoding="utf-8",
        )

        (staging / "_SUCCESS").touch(exist_ok=False)

        staging.rename(destination)

    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise

    return {
        "directory": str(destination),
        "manifest": manifest,
        "verification": verification,
    }
