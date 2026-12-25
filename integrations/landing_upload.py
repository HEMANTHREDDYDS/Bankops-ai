"""Verified synthetic banking file uploads to Unity Catalog."""

import hashlib
import io
import json
import re
from pathlib import Path

import yaml
from databricks.sdk.errors import NotFound

from data_generator.exporters.dataset_exporter import FILE_FORMATS
from data_generator.exporters.manifest import (
    calculate_sha256,
    verify_manifest,
)

ROOT_PATH = "/Volumes/bankops/bronze/landing"

CONFIG_PATH = Path(__file__).resolve().parents[1] / "configs" / "landing.yaml"

BATCH_PATTERN = re.compile(r"[0-9]{8}T[0-9]{6}_[a-f0-9]{12}")


def load_landing_config() -> dict:
    """Load and enforce landing-zone safety policies."""

    config = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))["landing"]

    required_true = (
        "enabled",
        "synthetic_only",
        "dry_run",
        "verify_remote_checksum",
        "require_success_marker",
    )

    for key in required_true:
        if config[key] is not True:
            raise ValueError(f"Unsafe landing policy: {key}")

    for key in ("overwrite", "allow_deletion"):
        if config[key] is not False:
            raise ValueError(f"Unsafe landing policy: {key}")

    if config["root_path"] != ROOT_PATH:
        raise ValueError("Unexpected landing destination")

    return config


def load_batch_manifest(batch: Path) -> dict:
    """Validate a completed local banking batch."""

    if not (batch / "_SUCCESS").is_file():
        raise ValueError("Local batch is incomplete")

    manifest = json.loads((batch / "manifest.json").read_text(encoding="utf-8"))

    if manifest["synthetic_only"] is not True:
        raise ValueError("Non-synthetic batch rejected")

    if manifest["quality_status"] != "PASS":
        raise ValueError("Batch failed quality validation")

    if manifest["project"] != "BankOps AI":
        raise ValueError("Unexpected project")

    if not BATCH_PATTERN.fullmatch(manifest["batch_id"]):
        raise ValueError("Invalid batch identifier")

    if batch.name != manifest["batch_id"]:
        raise ValueError("Batch directory mismatch")

    if batch.parent.name != manifest["profile"]:
        raise ValueError("Batch profile mismatch")

    entries = manifest["files"]

    if len(entries) != len(FILE_FORMATS):
        raise ValueError("Unexpected number of data files")

    if manifest["total_files"] != len(entries):
        raise ValueError("Manifest file count mismatch")

    expected_paths = {
        f"{entity}/{entity}.{file_format}"
        for entity, file_format in FILE_FORMATS.items()
    }

    actual_paths = {entry["relative_path"] for entry in entries}

    if actual_paths != expected_paths:
        raise ValueError("Unexpected batch file paths")

    for entry in entries:
        entity = entry["entity"]
        file_format = FILE_FORMATS.get(entity)

        if (
            file_format != entry["format"]
            or entry["relative_path"] != f"{entity}/{entity}.{file_format}"
        ):
            raise ValueError("Invalid entity file mapping")

    if manifest["total_bytes"] != sum(entry["size_bytes"] for entry in entries):
        raise ValueError("Manifest byte count mismatch")

    verification = verify_manifest(batch, manifest)

    if verification["status"] != "PASS":
        raise ValueError(f"Local integrity failure: {verification['issues']}")

    return manifest


def build_upload_plan(batch: Path) -> dict:
    """Build a validated upload plan without remote writes."""

    config = load_landing_config()
    manifest = load_batch_manifest(batch)

    profile = manifest["profile"]

    if profile not in config["allowed_profiles"]:
        raise ValueError("Profile not allowed")

    destination = f"{ROOT_PATH}/{profile}/{manifest['batch_id']}"

    files = []

    for entry in manifest["files"]:
        files.append(
            {
                "local_path": str(batch / entry["relative_path"]),
                "remote_path": (f"{destination}/{entry['relative_path']}"),
                "sha256": entry["sha256"],
                "size_bytes": entry["size_bytes"],
            }
        )

    manifest_path = batch / "manifest.json"

    files.append(
        {
            "local_path": str(manifest_path),
            "remote_path": f"{destination}/manifest.json",
            "sha256": calculate_sha256(manifest_path),
            "size_bytes": manifest_path.stat().st_size,
        }
    )

    return {
        "batch_id": manifest["batch_id"],
        "profile": profile,
        "synthetic_only": True,
        "destination": destination,
        "total_records": manifest["total_records"],
        "total_data_files": manifest["total_files"],
        "files": files,
        "success_marker": f"{destination}/_SUCCESS",
    }


def remote_fingerprint(client, remote_path: str) -> dict:
    """Read remote file bytes and calculate SHA-256."""

    response = client.files.download(remote_path)

    digest = hashlib.sha256()
    size = 0

    stream = response.contents

    if stream is None:
        raise ValueError("Remote download returned no stream")

    try:
        for chunk in iter(
            lambda: stream.read(1024 * 1024),
            b"",
        ):
            digest.update(chunk)
            size += len(chunk)

    finally:
        stream.close()

    return {
        "sha256": digest.hexdigest(),
        "size_bytes": size,
    }


def remote_file_exists(client, remote_path: str) -> bool:
    """Return False only when the remote file is not found."""

    try:
        client.files.get_metadata(remote_path)
    except NotFound:
        return False

    return True


def verify_remote_file(client, entry: dict) -> None:
    """Reject any remote file that differs from its manifest."""

    actual = remote_fingerprint(
        client,
        entry["remote_path"],
    )

    if (
        actual["sha256"] != entry["sha256"]
        or actual["size_bytes"] != entry["size_bytes"]
    ):
        raise ValueError(f"Remote integrity mismatch: {entry['remote_path']}")


def upload_batch(
    client,
    batch: Path,
    dry_run: bool = True,
) -> dict:
    """Upload and verify a batch without overwriting files."""

    plan = build_upload_plan(batch)

    if dry_run:
        return {
            **plan,
            "status": "DRY_RUN",
            "uploaded_files": 0,
            "reused_files": 0,
            "verified_files": 0,
        }

    uploaded = 0
    reused = 0

    completed = remote_file_exists(
        client,
        plan["success_marker"],
    )

    if completed:
        for entry in plan["files"]:
            verify_remote_file(client, entry)

        return {
            **plan,
            "status": "ALREADY_COMPLETE",
            "uploaded_files": 0,
            "reused_files": len(plan["files"]),
            "verified_files": len(plan["files"]),
        }

    # Check all existing files before making any writes.
    for entry in plan["files"]:
        if remote_file_exists(client, entry["remote_path"]):
            verify_remote_file(client, entry)

    client.files.create_directory(plan["destination"])

    for entry in plan["files"]:
        local_path = Path(entry["local_path"])
        remote_path = entry["remote_path"]

        if calculate_sha256(local_path) != entry["sha256"]:
            raise ValueError("Local file changed after planning")

        if remote_file_exists(client, remote_path):
            verify_remote_file(client, entry)
            reused += 1
            continue

        parent = remote_path.rsplit("/", 1)[0]

        client.files.create_directory(parent)

        with local_path.open("rb") as stream:
            client.files.upload(
                remote_path,
                stream,
                overwrite=False,
            )

        verify_remote_file(client, entry)

        uploaded += 1

    # Recheck the complete batch before publication.
    for entry in plan["files"]:
        verify_remote_file(client, entry)

    client.files.upload(
        plan["success_marker"],
        io.BytesIO(b""),
        overwrite=False,
    )

    if not remote_file_exists(
        client,
        plan["success_marker"],
    ):
        raise ValueError("Completion marker not found")

    return {
        **plan,
        "status": "PASS",
        "uploaded_files": uploaded,
        "reused_files": reused,
        "verified_files": len(plan["files"]),
    }
