"""Discover and validate completed banking data batches."""

import hashlib
import json
from pathlib import Path


class BatchValidationError(ValueError):
    """Raised when a landing batch fails validation."""


def calculate_checksum(path):
    """Calculate SHA-256 without loading the entire file."""

    digest = hashlib.sha256()

    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def discover_batches(root, profile="development"):
    """Discover completed batches for an allowed profile."""

    allowed = {
        "development",
        "integration",
        "performance",
        "scale",
    }

    if profile not in allowed:
        msg = f"Unsupported profile: {profile}"
        raise BatchValidationError(msg)

    directory = Path(root) / profile

    if not directory.is_dir():
        return []

    return sorted(
        path
        for path in directory.iterdir()
        if path.is_dir()
        and not path.is_symlink()
        and (path / "_SUCCESS").is_file()
        and (path / "manifest.json").is_file()
    )


def load_manifest(batch_path):
    """Load the manifest for a completed batch."""

    batch_path = Path(batch_path)

    if not (batch_path / "_SUCCESS").is_file():
        msg = "Batch success marker missing"
        raise BatchValidationError(msg)

    manifest_path = batch_path / "manifest.json"

    if not manifest_path.is_file():
        msg = "Batch manifest missing"
        raise BatchValidationError(msg)

    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        msg = "Unable to read batch manifest"
        raise BatchValidationError(msg) from error

    if not isinstance(manifest, dict):
        msg = "Manifest must be a JSON object"
        raise BatchValidationError(msg)

    if manifest.get("batch_id") != batch_path.name:
        msg = "Batch identity mismatch"
        raise BatchValidationError(msg)

    if manifest.get("synthetic_only") is not True:
        msg = "Only synthetic batches are permitted"
        raise BatchValidationError(msg)

    if manifest.get("quality_status") != "PASS":
        msg = "Source quality gate failed"
        raise BatchValidationError(msg)

    if manifest.get("profile") != batch_path.parent.name:
        msg = "Batch profile mismatch"
        raise BatchValidationError(msg)

    return manifest


def resolve_file(batch_path, relative_path):
    """Resolve a file safely within the batch directory."""

    root = Path(batch_path).resolve()
    relative = Path(relative_path)

    if relative.is_absolute() or ".." in relative.parts:
        msg = f"Unsafe file path: {relative_path}"
        raise BatchValidationError(msg)

    candidate = (root / relative).resolve()

    if not candidate.is_relative_to(root):
        msg = f"File escapes batch directory: {relative_path}"
        raise BatchValidationError(msg)

    if not candidate.is_file():
        msg = f"Source file missing: {relative_path}"
        raise BatchValidationError(msg)

    return candidate


def validate_batch(batch_path, registry):
    """Validate manifest coverage and source file integrity."""

    manifest = load_manifest(batch_path)

    entries = manifest.get("files")

    if not isinstance(entries, list) or not entries:
        msg = "Manifest file inventory missing"
        raise BatchValidationError(msg)

    validated = {}
    used_paths = set()

    for entry in entries:
        entity = entry["entity"]

        if entity in validated:
            msg = f"Duplicate manifest entity: {entity}"
            raise BatchValidationError(msg)

        if entity not in registry.list_sources():
            msg = f"Unknown manifest entity: {entity}"
            raise BatchValidationError(msg)

        source = registry.get_source(entity)

        if entry["format"] != source["manifest_format"]:
            msg = f"File format mismatch: {entity}"
            raise BatchValidationError(msg)

        path = resolve_file(batch_path, entry["relative_path"])

        if path in used_paths:
            msg = f"Duplicate source file: {path.name}"
            raise BatchValidationError(msg)

        used_paths.add(path)

        if path.stat().st_size != entry["size_bytes"]:
            msg = f"File size mismatch: {entity}"
            raise BatchValidationError(msg)

        checksum = calculate_checksum(path)

        if checksum != entry["sha256"]:
            msg = f"Checksum mismatch: {entity}"
            raise BatchValidationError(msg)

        count = entry["record_count"]

        if type(count) is not int or count < 0:
            msg = f"Invalid record count: {entity}"
            raise BatchValidationError(msg)

        validated[entity] = {
            **entry,
            "resolved_path": str(path),
            "integrity_status": "PASS",
        }

    if set(validated) != set(registry.list_sources()):
        msg = "Batch entity coverage mismatch"
        raise BatchValidationError(msg)

    total_records = sum(entry["record_count"] for entry in validated.values())

    total_bytes = sum(entry["size_bytes"] for entry in validated.values())

    if total_records != manifest["total_records"]:
        msg = "Manifest record total mismatch"
        raise BatchValidationError(msg)

    if total_bytes != manifest["total_bytes"]:
        msg = "Manifest byte total mismatch"
        raise BatchValidationError(msg)

    if len(validated) != manifest["total_files"]:
        msg = "Manifest file total mismatch"
        raise BatchValidationError(msg)

    return {
        "manifest": manifest,
        "files": validated,
        "total_records": total_records,
        "total_bytes": total_bytes,
        "status": "PASS",
    }
