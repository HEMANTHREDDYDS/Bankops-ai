"""Reusable dry-run banking ingestion engine."""

from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from ingestion.batch_discovery import validate_batch
from ingestion.metadata_registry import MetadataRegistry


class IngestionEngine:
    """Build validated ingestion plans without writing data."""

    def __init__(self, registry=None):
        self.registry = registry or MetadataRegistry()

    def prepare_batch(self, batch_path):
        """Validate a batch and resolve its ingestion plan."""

        batch_path = Path(batch_path)

        validation = validate_batch(batch_path, self.registry)

        manifest = validation["manifest"]

        run_id = str(uuid4())

        plan = []

        for source in self.registry.get_execution_plan():
            entity = source["entity"]
            file = validation["files"][entity]

            plan.append(
                {
                    "run_id": run_id,
                    "batch_id": manifest["batch_id"],
                    "execution_layer": source["execution_layer"],
                    "entity": entity,
                    "source_system": source["source_system"],
                    "source_path": file["resolved_path"],
                    "relative_path": file["relative_path"],
                    "format": source["format"],
                    "ingestion_type": source["ingestion_type"],
                    "execution_mode": "bootstrap_batch",
                    "target_table": source["target_table"],
                    "primary_key": source["primary_key"],
                    "dependencies": source["dependencies"],
                    "expected_records": file["record_count"],
                    "size_bytes": file["size_bytes"],
                    "sha256": file["sha256"],
                    "status": "READY",
                }
            )

        return {
            "run_id": run_id,
            "batch_id": manifest["batch_id"],
            "profile": manifest["profile"],
            "created_at": datetime.now(UTC).isoformat(),
            "synthetic_only": True,
            "dry_run": True,
            "total_entities": len(plan),
            "expected_records": validation["total_records"],
            "total_bytes": validation["total_bytes"],
            "execution_layers": self.registry.get_execution_layers(),
            "plan": plan,
            "status": "READY",
        }

    def execute(self, batch_path, *, dry_run=True):
        """Execute a read-only ingestion planning run."""

        if dry_run is not True:
            msg = "Live ingestion is not implemented"
            raise NotImplementedError(msg)

        report = self.prepare_batch(batch_path)

        for task in report["plan"]:
            task["status"] = "DRY_RUN_PASS"

        report["status"] = "DRY_RUN_PASS"
        report["records_written"] = 0
        report["tables_modified"] = 0

        return report
