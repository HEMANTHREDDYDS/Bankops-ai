"""Tests for batch validation and ingestion planning."""

import json

import pytest

from ingestion.batch_discovery import (
    BatchValidationError,
    calculate_checksum,
    discover_batches,
    load_manifest,
    validate_batch,
)
from ingestion.engine import IngestionEngine
from ingestion.metadata_registry import MetadataRegistry


@pytest.fixture
def registry():
    return MetadataRegistry()


@pytest.fixture
def batch(tmp_path, registry):
    path = tmp_path / "development" / "TEST_BATCH_001"
    path.mkdir(parents=True)

    files = []

    for entity in registry.list_sources():
        source = registry.get_source(entity)
        file_format = source["manifest_format"]

        filename = f"{entity}.{file_format}"
        file = path / filename

        file.write_text(
            "synthetic test payload\n",
            encoding="utf-8",
        )

        files.append(
            {
                "entity": entity,
                "relative_path": filename,
                "format": file_format,
                "record_count": 1,
                "size_bytes": file.stat().st_size,
                "sha256": calculate_checksum(file),
            }
        )

    manifest = {
        "batch_id": path.name,
        "profile": "development",
        "synthetic_only": True,
        "quality_status": "PASS",
        "total_records": 8,
        "total_files": 8,
        "total_bytes": sum(entry["size_bytes"] for entry in files),
        "files": files,
    }

    (path / "manifest.json").write_text(
        json.dumps(manifest),
        encoding="utf-8",
    )

    (path / "_SUCCESS").touch()

    return path


def update_manifest(batch, change):
    path = batch / "manifest.json"
    manifest = json.loads(path.read_text())
    change(manifest)
    path.write_text(json.dumps(manifest))


def test_batch_discovery(batch):
    assert discover_batches(batch.parent.parent) == [batch]


def test_incomplete_batch_discovery(batch):
    (batch / "_SUCCESS").unlink()

    assert discover_batches(batch.parent.parent) == []


def test_valid_manifest(batch):
    assert load_manifest(batch)["quality_status"] == "PASS"


def test_valid_batch(batch, registry):
    result = validate_batch(batch, registry)

    assert result["status"] == "PASS"
    assert result["total_records"] == 8


def test_missing_marker(batch):
    (batch / "_SUCCESS").unlink()

    with pytest.raises(BatchValidationError, match="success marker"):
        load_manifest(batch)


def test_missing_manifest(batch):
    (batch / "manifest.json").unlink()

    with pytest.raises(BatchValidationError, match="manifest missing"):
        load_manifest(batch)


@pytest.mark.parametrize(
    ("key", "value", "message"),
    [
        ("batch_id", "WRONG", "identity mismatch"),
        ("profile", "scale", "profile mismatch"),
        ("synthetic_only", False, "synthetic batches"),
        ("quality_status", "FAIL", "quality gate"),
    ],
)
def test_invalid_manifest(batch, key, value, message):
    update_manifest(batch, lambda m: m.update({key: value}))

    with pytest.raises(BatchValidationError, match=message):
        load_manifest(batch)


def test_missing_file(batch, registry):
    (batch / "customers.csv").unlink()

    with pytest.raises(BatchValidationError, match="file missing"):
        validate_batch(batch, registry)


def test_file_size_mismatch(batch, registry):
    (batch / "customers.csv").write_text("corrupted")

    with pytest.raises(BatchValidationError, match="size mismatch"):
        validate_batch(batch, registry)


def test_checksum_mismatch(batch, registry):
    path = batch / "customers.csv"
    original = path.read_bytes()

    path.write_bytes(b"X" * len(original))

    with pytest.raises(BatchValidationError, match="Checksum mismatch"):
        validate_batch(batch, registry)


def test_duplicate_entity(batch, registry):
    update_manifest(batch, lambda m: m["files"].append(m["files"][0]))

    with pytest.raises(BatchValidationError, match="Duplicate manifest"):
        validate_batch(batch, registry)


def test_missing_entity(batch, registry):
    update_manifest(batch, lambda m: m["files"].pop())

    with pytest.raises(BatchValidationError, match="coverage mismatch"):
        validate_batch(batch, registry)


def test_invalid_format(batch, registry):
    update_manifest(
        batch,
        lambda m: m["files"][0].update({"format": "xml"}),
    )

    with pytest.raises(BatchValidationError, match="format mismatch"):
        validate_batch(batch, registry)


def test_unsafe_path(batch, registry):
    update_manifest(
        batch,
        lambda m: m["files"][0].update({"relative_path": "../outside.csv"}),
    )

    with pytest.raises(BatchValidationError, match="Unsafe file path"):
        validate_batch(batch, registry)


def test_record_total_mismatch(batch, registry):
    update_manifest(batch, lambda m: m.update({"total_records": 999}))

    with pytest.raises(BatchValidationError, match="record total"):
        validate_batch(batch, registry)


def test_byte_total_mismatch(batch, registry):
    update_manifest(batch, lambda m: m.update({"total_bytes": 999}))

    with pytest.raises(BatchValidationError, match="byte total"):
        validate_batch(batch, registry)


def test_file_total_mismatch(batch, registry):
    update_manifest(batch, lambda m: m.update({"total_files": 999}))

    with pytest.raises(BatchValidationError, match="file total"):
        validate_batch(batch, registry)


def test_execution_plan(batch, registry):
    engine = IngestionEngine(registry)
    report = engine.prepare_batch(batch)

    assert report["total_entities"] == 8
    assert report["expected_records"] == 8
    assert report["status"] == "READY"


def test_dependency_order(batch, registry):
    report = IngestionEngine(registry).prepare_batch(batch)

    positions = {task["entity"]: index for index, task in enumerate(report["plan"])}

    for task in report["plan"]:
        for dependency in task["dependencies"]:
            assert positions[dependency] < positions[task["entity"]]


def test_dry_run(batch, registry):
    report = IngestionEngine(registry).execute(batch)

    assert report["status"] == "DRY_RUN_PASS"
    assert report["records_written"] == 0
    assert report["tables_modified"] == 0


def test_live_execution_blocked(batch, registry):
    engine = IngestionEngine(registry)

    with pytest.raises(NotImplementedError, match="Live ingestion"):
        engine.execute(batch, dry_run=False)


def test_unique_run_ids(batch, registry):
    engine = IngestionEngine(registry)

    first = engine.execute(batch)
    second = engine.execute(batch)

    assert first["run_id"] != second["run_id"]
    assert first["batch_id"] == second["batch_id"]


def test_original_files_preserved(batch, registry):
    before = {
        path.name: calculate_checksum(path)
        for path in batch.iterdir()
        if path.is_file()
    }

    IngestionEngine(registry).execute(batch)

    after = {
        path.name: calculate_checksum(path)
        for path in batch.iterdir()
        if path.is_file()
    }

    assert before == after
