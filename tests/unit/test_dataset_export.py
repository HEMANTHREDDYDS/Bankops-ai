"""Tests for quality-gated banking dataset exports."""

import json
import shutil
from copy import deepcopy
from pathlib import Path

import pytest

from data_generator.exporters.dataset_exporter import export_dataset
from data_generator.exporters.manifest import (
    calculate_sha256,
    count_file_records,
    verify_manifest,
)
from data_generator.pipeline import generate_dataset


@pytest.fixture(scope="module")
def baseline():
    return generate_dataset("development")


@pytest.fixture(scope="module")
def exported(baseline, tmp_path_factory):
    root = tmp_path_factory.mktemp("exports")
    return export_dataset(baseline, root)


@pytest.fixture
def copied_batch(exported, tmp_path):
    destination = tmp_path / "batch"

    shutil.copytree(
        exported["directory"],
        destination,
    )

    return destination


def test_export_file_count(exported):
    assert exported["manifest"]["total_files"] == 8


def test_export_record_count(exported):
    assert exported["manifest"]["total_records"] == 23251


def test_quality_gate_passed(exported):
    assert exported["manifest"]["quality_status"] == "PASS"


def test_integrity_passed(exported):
    assert exported["verification"]["status"] == "PASS"


def test_success_marker(exported):
    root = Path(exported["directory"])
    assert (root / "_SUCCESS").is_file()


def test_manifest_exists(exported):
    root = Path(exported["directory"])
    assert (root / "manifest.json").is_file()


def test_manifest_matches_result(exported):
    root = Path(exported["directory"])

    saved = json.loads((root / "manifest.json").read_text())

    assert saved == exported["manifest"]


def test_all_data_files_exist(exported):
    root = Path(exported["directory"])

    for entry in exported["manifest"]["files"]:
        assert (root / entry["relative_path"]).is_file()


def test_csv_file_count(exported):
    entries = exported["manifest"]["files"]

    assert sum(entry["format"] == "csv" for entry in entries) == 5


def test_jsonl_file_count(exported):
    entries = exported["manifest"]["files"]

    assert sum(entry["format"] == "jsonl" for entry in entries) == 3


def test_file_checksums(exported):
    root = Path(exported["directory"])

    for entry in exported["manifest"]["files"]:
        assert calculate_sha256(root / entry["relative_path"]) == entry["sha256"]


def test_individual_record_counts(exported):
    root = Path(exported["directory"])

    for entry in exported["manifest"]["files"]:
        assert (
            count_file_records(
                root / entry["relative_path"],
                entry["format"],
            )
            == entry["record_count"]
        )


def test_total_bytes(exported):
    manifest = exported["manifest"]

    assert manifest["total_bytes"] == sum(
        entry["size_bytes"] for entry in manifest["files"]
    )


def test_nested_cdc_preserved(exported):
    root = Path(exported["directory"])

    path = root / "customer_changes" / "customer_changes.jsonl"

    with path.open() as file:
        events = [json.loads(line) for line in file]

    updates = [event for event in events if event["operation"] == "UPDATE"]

    assert updates
    assert isinstance(updates[0]["before"], dict)
    assert isinstance(updates[0]["after"], dict)


def test_tampered_file_detected(exported, copied_batch):
    path = copied_batch / "transactions/transactions.jsonl"

    with path.open("a") as file:
        file.write("{}\n")

    report = verify_manifest(
        copied_batch,
        exported["manifest"],
    )

    assert report["status"] == "FAIL"

    assert any("CHECKSUM_MISMATCH" in issue for issue in report["issues"])


def test_missing_file_detected(exported, copied_batch):
    path = copied_batch / "loans/loans.csv"
    path.unlink()

    report = verify_manifest(
        copied_batch,
        exported["manifest"],
    )

    assert report["status"] == "FAIL"


def test_invalid_manifest_path(exported):
    manifest = deepcopy(exported["manifest"])

    manifest["files"][0]["relative_path"] = "../../outside.csv"

    report = verify_manifest(
        Path(exported["directory"]),
        manifest,
    )

    assert report["status"] == "FAIL"

    assert any("UNSAFE_PATH" in issue for issue in report["issues"])


def test_corrupted_dataset_blocked(baseline, tmp_path):
    corrupted = deepcopy(baseline)

    corrupted["datasets"]["transactions"].pop()

    with pytest.raises(ValueError, match="quality gate"):
        export_dataset(corrupted, tmp_path)

    assert not list(tmp_path.iterdir())


def test_non_synthetic_export_blocked(baseline, tmp_path):
    corrupted = deepcopy(baseline)

    corrupted["metadata"]["synthetic_only"] = False

    with pytest.raises(ValueError, match="synthetic"):
        export_dataset(corrupted, tmp_path)


def test_unique_batches(baseline, exported, tmp_path):
    second = export_dataset(baseline, tmp_path)

    assert second["manifest"]["batch_id"] != exported["manifest"]["batch_id"]


def test_reproducible_file_content(
    baseline,
    exported,
    tmp_path,
):
    second = export_dataset(baseline, tmp_path)

    first_hashes = {
        entry["entity"]: entry["sha256"] for entry in exported["manifest"]["files"]
    }

    second_hashes = {
        entry["entity"]: entry["sha256"] for entry in second["manifest"]["files"]
    }

    assert first_hashes == second_hashes


def test_no_staging_directories(exported):
    parent = Path(exported["directory"]).parent

    assert not list(parent.glob("*.staging"))
