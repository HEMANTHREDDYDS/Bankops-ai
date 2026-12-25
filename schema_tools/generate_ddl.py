"""Generate Delta Lake DDL from banking data contracts."""

import re
from pathlib import Path

from validation.validate_contracts import load_contract

OUTPUT_PATH = (
    Path(__file__).resolve().parents[1]
    / "databricks"
    / "schemas"
    / "create_bronze_tables.sql"
)

TYPE_MAPPING = {
    "string": "STRING",
    "integer": "INT",
    "long": "BIGINT",
    "date": "DATE",
    "timestamp": "TIMESTAMP",
    "boolean": "BOOLEAN",
    "decimal": "DECIMAL(18, 2)",
}


def quote_identifier(name: str) -> str:
    """Validate and quote a SQL identifier."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"Invalid SQL identifier: {name}")

    return f"`{name}`"


def build_customer_struct(contract: dict) -> str:
    """Generate the nested customer CDC structure."""
    fields = contract["entities"]["customers"]["fields"]

    columns = [
        f"{quote_identifier(name)}: {TYPE_MAPPING[data_type]}"
        for name, data_type in fields.items()
    ]

    return f"STRUCT<{', '.join(columns)}>"


def resolve_sql_type(
    entity: str,
    field: str,
    data_type: str,
    contract: dict,
) -> str:
    """Resolve logical contract types into SQL types."""
    if data_type == "object":
        if entity == "customer_changes" and field in {"before", "after"}:
            return build_customer_struct(contract)

        raise ValueError(f"Unsupported object field: {entity}.{field}")

    return TYPE_MAPPING[data_type]


def generate_table_ddl(
    entity: str,
    definition: dict,
    contract: dict,
) -> str:
    """Generate a managed Delta table definition."""
    columns = []

    for field, data_type in definition["fields"].items():
        sql_type = resolve_sql_type(
            entity,
            field,
            data_type,
            contract,
        )

        columns.append(f"    {quote_identifier(field)} {sql_type}")

    column_sql = ",\n".join(columns)
    table_name = quote_identifier(entity)

    return (
        f"CREATE TABLE IF NOT EXISTS "
        f"bankops.bronze.{table_name} (\n"
        f"{column_sql}\n"
        f")\n"
        f"USING DELTA\n"
        f"COMMENT 'BankOps AI bronze {entity} records';"
    )


def generate_all_ddl(contract: dict) -> str:
    """Generate all banking table definitions."""
    statements = [
        generate_table_ddl(entity, definition, contract)
        for entity, definition in contract["entities"].items()
    ]

    header = (
        "-- BankOps AI generated banking schemas\n"
        "-- Source: contracts/banking_entities.yaml\n"
        "-- Managed Delta tables\n"
        "-- Do not edit manually\n\n"
    )

    return header + "\n\n".join(statements) + "\n"


def main() -> None:
    """Generate and save banking table DDL."""
    contract = load_contract()
    ddl = generate_all_ddl(contract)

    OUTPUT_PATH.write_text(ddl, encoding="utf-8")

    print("=" * 60)
    print("BANKOPS AI - DELTA DDL GENERATOR")
    print("=" * 60)

    for entity in contract["entities"]:
        print(f"[PASS] bankops.bronze.{entity}")

    print("\nGENERATION SUMMARY")
    print(f"Tables generated: {len(contract['entities'])}")
    print(f"Output: {OUTPUT_PATH}")
    print("[PASS] Delta table definitions generated")


if __name__ == "__main__":
    main()
