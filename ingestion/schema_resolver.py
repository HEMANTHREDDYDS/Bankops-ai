"""Resolve Spark schemas from existing banking contracts."""

from schema_tools.generate_ddl import (
    quote_identifier,
    resolve_sql_type,
)
from validation.validate_contracts import load_contract


def resolve_schema(entity, contract=None):
    """Generate a Spark-compatible DDL schema."""

    if contract is None:
        contract = load_contract()

    if entity not in contract["entities"]:
        raise KeyError(f"Unknown entity: {entity}")

    fields = contract["entities"][entity]["fields"]

    return ", ".join(
        f"{quote_identifier(field)} {resolve_sql_type(entity, field, dtype, contract)}"
        for field, dtype in fields.items()
    )


def resolve_all_schemas(contract=None):
    """Resolve every registered banking schema."""

    if contract is None:
        contract = load_contract()

    return {entity: resolve_schema(entity, contract) for entity in contract["entities"]}
