"""Tests for verified Unity Catalog landing uploads."""

import io
import json
import shutil
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import NotFound

from data_generator.exporters.dataset_exporter import export_dataset
from data_generator.pipeline import generate_dataset
from integrations.landing_upload import (
    build_upload_plan,
    upload_batch,
)


class FakeFiles:
    """In-memory simulation of the Databricks Files API."""

    def __init__(self):
        self.storage = {}
        self.directories = set()
        self.upload_calls = []

    def create_directory(self, path):
        self.directories.add(path)

    def get_metadata(self, path):
        if path not in self.storage:
            raise NotFound("File not found")

        return SimpleNamespace(content_length=len(self.storage[path]))

    def upload(self, path, stream, overwrite=False):
        if path in self.storage and not overwrite:
            raise FileExistsError(path)

        self.storage[path] = stream.read()
        self.upload_calls.append(path)

    def download(self, path):
        if path not in self.storage:
            raise NotFound("File not found")

        return SimpleNamespace(contents=io.BytesIO(self.storage[path]))


@pytest.fixture(scope="module")
def batch(tmp_path_factory):
    from pathlib import Path

    result = generate_dataset("development")

    exported = export_dataset(
        result,
        tmp_path_factory.mktemp("landing"),
    )

    return Path(exported["directory"])


@pytest.fixture
def client():
    return SimpleNamespace(files=FakeFiles())


def test_plan_record_count(batch):
    plan = build_upload_plan(batch)

    assert plan["total_records"] == 23251


def test_plan_file_count(batch):
    plan = build_upload_plan(batch)

    assert plan["total_data_files"] == 8
    assert len(plan["files"]) == 9


def test_destination_restricted(batch):
    plan = build_upload_plan(batch)

    assert plan["destination"].startswith(
        "/Volumes/bankops/bronze/landing/development/"
    )


def test_dry_run_no_writes(batch, client):
    report = upload_batch(client, batch)

    assert report["status"] == "DRY_RUN"
    assert client.files.storage == {}
    assert client.files.directories == set()


def test_dry_run_without_client(batch):
    report = upload_batch(None, batch)

    assert report["status"] == "DRY_RUN"


def test_successful_upload(batch, client):
    report = upload_batch(
        client,
        batch,
        dry_run=False,
    )

    assert report["status"] == "PASS"
    assert report["uploaded_files"] == 9
    assert report["verified_files"] == 9
    assert len(client.files.storage) == 10


def test_completion_marker_published_last(batch, client):
    report = upload_batch(
        client,
        batch,
        dry_run=False,
    )

    assert client.files.upload_calls[-1] == (report["success_marker"])


def test_repeat_upload_is_idempotent(batch, client):
    upload_batch(client, batch, dry_run=False)

    second = upload_batch(
        client,
        batch,
        dry_run=False,
    )

    assert second["status"] == "ALREADY_COMPLETE"
    assert second["uploaded_files"] == 0
    assert len(client.files.upload_calls) == 10


def test_resume_partial_upload(batch, client):
    from pathlib import Path

    plan = build_upload_plan(batch)

    entry = plan["files"][0]

    client.files.storage[entry["remote_path"]] = Path(entry["local_path"]).read_bytes()

    report = upload_batch(
        client,
        batch,
        dry_run=False,
    )

    assert report["reused_files"] == 1
    assert report["uploaded_files"] == 8
    assert report["status"] == "PASS"


def test_conflicting_remote_file_blocked(batch, client):
    plan = build_upload_plan(batch)

    path = plan["files"][0]["remote_path"]

    client.files.storage[path] = b"corrupted"

    with pytest.raises(ValueError, match="integrity"):
        upload_batch(client, batch, dry_run=False)

    assert client.files.storage[path] == b"corrupted"
    assert client.files.upload_calls == []
    assert plan["success_marker"] not in client.files.storage


def test_completed_batch_corruption_detected(batch, client):
    report = upload_batch(
        client,
        batch,
        dry_run=False,
    )

    path = report["files"][0]["remote_path"]

    client.files.storage[path] = b"corrupted"

    with pytest.raises(ValueError, match="integrity"):
        upload_batch(client, batch, dry_run=False)


def test_incomplete_local_batch_blocked(batch, tmp_path):
    destination = tmp_path / batch.parent.name / batch.name

    shutil.copytree(batch, destination)

    (destination / "_SUCCESS").unlink()

    with pytest.raises(ValueError, match="incomplete"):
        build_upload_plan(destination)


def test_non_synthetic_manifest_blocked(batch, tmp_path):
    destination = tmp_path / batch.parent.name / batch.name

    shutil.copytree(batch, destination)

    path = destination / "manifest.json"

    manifest = json.loads(path.read_text())
    manifest["synthetic_only"] = False

    path.write_text(json.dumps(manifest))

    with pytest.raises(ValueError, match="synthetic"):
        build_upload_plan(destination)


def test_invalid_batch_id_blocked(batch, tmp_path):
    destination = tmp_path / batch.parent.name / batch.name

    shutil.copytree(batch, destination)

    path = destination / "manifest.json"

    manifest = json.loads(path.read_text())
    manifest["batch_id"] = "../../unsafe"

    path.write_text(json.dumps(manifest))

    with pytest.raises(ValueError, match="identifier"):
        build_upload_plan(destination)


def test_local_file_corruption_blocked(batch, tmp_path):
    destination = tmp_path / batch.parent.name / batch.name

    shutil.copytree(batch, destination)

    path = destination / "branches/branches.csv"

    with path.open("a") as stream:
        stream.write("CORRUPTED\n")

    with pytest.raises(ValueError, match="integrity"):
        build_upload_plan(destination)


def test_remote_upload_failure_blocks_completion(
    batch,
    client,
    monkeypatch,
):
    plan = build_upload_plan(batch)

    original = client.files.upload

    def failing_upload(path, stream, overwrite=False):
        if path.endswith("transactions.jsonl"):
            raise OSError("Simulated transfer failure")

        original(path, stream, overwrite=overwrite)

    monkeypatch.setattr(
        client.files,
        "upload",
        failing_upload,
    )

    with pytest.raises(OSError, match="transfer failure"):
        upload_batch(client, batch, dry_run=False)

    assert plan["success_marker"] not in client.files.storage
