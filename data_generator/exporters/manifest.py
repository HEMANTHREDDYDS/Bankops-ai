"""Dataset manifest and file integrity validation."""

import csv
import hashlib
import json
from pathlib import Path


def calculate_sha256(path: Path) -> str:
    """Calculate SHA-256 without loading the entire file."""

    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b"",
        ):
            digest.update(chunk)

    return digest.hexdigest()


def count_file_records(
    path: Path,
    file_format: str,
) -> int:
    """Count logical records in an exported file."""

    with path.open(
        encoding="utf-8",
        newline="",
    ) as file:
        if file_format == "csv":
            reader = csv.DictReader(file)
            return sum(1 for _ in reader)

        if file_format == "jsonl":
            count = 0

            for line in file:
                if not line.strip():
                    raise ValueError("Blank JSONL record")

                payload = json.loads(line)

                if not isinstance(payload, dict):
                    raise TypeError("Expected JSON object")

                count += 1

            return count

    raise ValueError("Unsupported file format")


def build_file_entry(
    entity: str,
    path: Path,
    root: Path,
    file_format: str,
    record_count: int,
) -> dict:
    """Build file-level manifest metadata."""

    return {
        "entity": entity,
        "relative_path": path.relative_to(root).as_posix(),
        "format": file_format,
        "record_count": record_count,
        "size_bytes": path.stat().st_size,
        "sha256": calculate_sha256(path),
    }


def verify_manifest(root: Path, manifest: dict) -> dict:
    """Verify files against recorded manifest metadata."""

    issues = []
    verified_records = 0
    seen = set()

    for entry in manifest["files"]:
        relative_path = entry["relative_path"]
        path = (root / relative_path).resolve()

        if not path.is_relative_to(root.resolve()):
            issues.append(f"UNSAFE_PATH: {relative_path}")
            continue

        if relative_path in seen:
            issues.append(f"DUPLICATE_FILE: {relative_path}")
            continue

        seen.add(relative_path)

        if not path.is_file():
            issues.append(f"MISSING_FILE: {relative_path}")
            continue

        if path.stat().st_size != entry["size_bytes"]:
            issues.append(f"SIZE_MISMATCH: {relative_path}")

        if calculate_sha256(path) != entry["sha256"]:
            issues.append(f"CHECKSUM_MISMATCH: {relative_path}")

        try:
            actual_count = count_file_records(
                path,
                entry["format"],
            )
        except (ValueError, TypeError, csv.Error, UnicodeError):
            issues.append(f"INVALID_CONTENT: {relative_path}")
            continue

        verified_records += actual_count

        if actual_count != entry["record_count"]:
            issues.append(f"COUNT_MISMATCH: {relative_path}")

    if verified_records != manifest["total_records"]:
        issues.append("TOTAL_RECORD_COUNT_MISMATCH")

    return {
        "status": "PASS" if not issues else "FAIL",
        "total_files": len(manifest["files"]),
        "verified_records": verified_records,
        "total_issues": len(issues),
        "issues": issues,
    }
