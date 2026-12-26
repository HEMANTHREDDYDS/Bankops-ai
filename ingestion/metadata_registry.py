"""Central metadata registry for banking ingestion."""

from copy import deepcopy
from graphlib import TopologicalSorter
from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]

SUPPORTED_FORMATS = {"csv", "json"}
SUPPORTED_TYPES = {"batch", "incremental", "streaming", "cdc"}


def load_yaml(path):
    """Load a YAML mapping."""
    with Path(path).open(encoding="utf-8") as handle:
        content = yaml.safe_load(handle)

    if not isinstance(content, dict):
        msg = f"Invalid YAML mapping: {path}"
        raise TypeError(msg)

    return content


class MetadataRegistry:
    """Resolve and validate banking ingestion metadata."""

    def __init__(self, root=None):
        self.root = Path(root or PROJECT_ROOT)

        self.config = load_yaml(self.root / "configs/ingestion.yaml")["ingestion"]

        self.source_config = load_yaml(self.root / "configs/sources.yaml")["sources"]

        self.contracts = load_yaml(self.root / "contracts/banking_entities.yaml")[
            "entities"
        ]

        self.landing = load_yaml(self.root / "configs/landing.yaml")["landing"]

        self.dependencies = self.config["dependencies"]

        self.sources = self._build_registry()

        self.validate()

    def _build_registry(self):
        registry = {}

        all_sources = [
            *self.source_config,
            *self.config["reference_sources"],
        ]

        for source in all_sources:
            name = source["name"]

            if name in registry:
                msg = f"Duplicate source: {name}"
                raise ValueError(msg)

            if name not in self.contracts:
                msg = f"Missing entity contract: {name}"
                raise ValueError(msg)

            contract = self.contracts[name]

            metadata = deepcopy(source)

            metadata["catalog"] = self.config["catalog"]

            metadata["full_target_table"] = (
                f"{self.config['catalog']}.{source['target_table']}"
            )

            metadata["contract"] = deepcopy(contract)

            metadata["dependencies"] = list(self.dependencies.get(name, []))

            metadata["landing_root"] = self.landing["root_path"]

            metadata["manifest_format"] = (
                "jsonl" if source["format"] == "json" else source["format"]
            )

            metadata["execution_mode"] = self.config["execution"]["mode"]

            registry[name] = metadata

        return registry

    def validate(self):
        """Validate registry coverage and safety policies."""

        if set(self.sources) != set(self.contracts):
            msg = "Source and contract coverage mismatch"
            raise ValueError(msg)

        if set(self.sources) != set(self.dependencies):
            msg = "Dependency coverage mismatch"
            raise ValueError(msg)

        if self.config["catalog"] != "bankops":
            msg = "Unexpected target catalog"
            raise ValueError(msg)

        if self.config["target_schema"] != "bronze":
            msg = "Unexpected target schema"
            raise ValueError(msg)

        if not self.config["synthetic_only"]:
            msg = "Only synthetic data is permitted"
            raise ValueError(msg)

        if not self.landing["synthetic_only"]:
            msg = "Landing must contain synthetic data only"
            raise ValueError(msg)

        if self.config["landing"]["root_path"] != self.landing["root_path"]:
            msg = "Landing root configuration mismatch"
            raise ValueError(msg)

        if self.config["execution"]["allow_overwrite"]:
            msg = "Overwrite is not permitted"
            raise ValueError(msg)

        if self.config["execution"]["allow_delete"]:
            msg = "Deletion is not permitted"
            raise ValueError(msg)

        for name, source in self.sources.items():
            self._validate_source(name, source)

        # Detect circular dependencies.
        tuple(TopologicalSorter(self.dependencies).static_order())

        return True

    def _validate_source(self, name, source):
        contract = source["contract"]
        fields = contract["fields"]

        if source["format"] not in SUPPORTED_FORMATS:
            msg = f"Unsupported format: {name}"
            raise ValueError(msg)

        if source["ingestion_type"] not in SUPPORTED_TYPES:
            msg = f"Unsupported ingestion type: {name}"
            raise ValueError(msg)

        if source["target_table"] != f"bronze.{name}":
            msg = f"Invalid target table: {name}"
            raise ValueError(msg)

        contract_keys = contract["primary_key"]

        if isinstance(contract_keys, str):
            contract_keys = [contract_keys]

        if source["primary_key"] != contract_keys:
            msg = f"Primary key mismatch: {name}"
            raise ValueError(msg)

        if not all(key in fields for key in contract_keys):
            msg = f"Primary key field missing: {name}"
            raise ValueError(msg)

        for dependency in source["dependencies"]:
            if dependency not in self.sources:
                msg = f"Unknown dependency: {dependency}"
                raise ValueError(msg)

        required_metadata = {
            "batch": [],
            "incremental": ["watermark_column"],
            "streaming": ["event_time_column"],
            "cdc": [
                "business_key",
                "sequence_column",
                "event_time_column",
            ],
        }

        for attribute in required_metadata[source["ingestion_type"]]:
            if not source.get(attribute):
                msg = f"Missing {attribute}: {name}"
                raise ValueError(msg)

        for attribute in (
            "watermark_column",
            "event_time_column",
            "sequence_column",
        ):
            column = source.get(attribute)

            if column and column not in fields:
                msg = f"Unknown metadata column: {name}.{column}"
                raise ValueError(msg)

        if source["ingestion_type"] == "cdc":
            business_key = contract["business_key"]

            if isinstance(business_key, str):
                business_key = [business_key]

            if source["business_key"] != business_key:
                msg = f"CDC business key mismatch: {name}"
                raise ValueError(msg)

            if source["sequence_column"] != contract["sequence_column"]:
                msg = f"CDC sequence mismatch: {name}"
                raise ValueError(msg)

    def get_source(self, name):
        """Return a defensive copy of one source."""
        if name not in self.sources:
            msg = f"Unknown source: {name}"
            raise KeyError(msg)

        return deepcopy(self.sources[name])

    def list_sources(self):
        return sorted(self.sources)

    def get_sources_by_type(self, ingestion_type):
        return [
            self.get_source(name)
            for name in self.list_sources()
            if self.sources[name]["ingestion_type"] == ingestion_type
        ]

    def get_execution_layers(self):
        sorter = TopologicalSorter(self.dependencies)
        sorter.prepare()

        layers = []

        while sorter.is_active():
            ready = sorted(sorter.get_ready())
            layers.append(ready)
            sorter.done(*ready)

        return layers

    def get_execution_plan(self):
        plan = []

        for layer_number, layer in enumerate(self.get_execution_layers(), start=1):
            for name in layer:
                source = self.get_source(name)

                plan.append(
                    {
                        "execution_layer": layer_number,
                        "entity": name,
                        "source_system": source["system"],
                        "format": source["manifest_format"],
                        "ingestion_type": source["ingestion_type"],
                        "execution_mode": source["execution_mode"],
                        "target_table": source["full_target_table"],
                        "primary_key": source["primary_key"],
                        "dependencies": source["dependencies"],
                        "required": source["required"],
                    }
                )

        return plan
