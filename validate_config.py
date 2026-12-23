
from configs.loader import (
    ConfigurationError,
    load_project_config,
    load_sources_config,
)


def main() -> None:
    print("BANKOPS AI - CONFIGURATION VALIDATION")
    print()

    project = load_project_config()
    sources = load_sources_config()

    print(f"Project     : {project['project']['name']}")
    print(f"Environment : {project['project']['environment']}")
    print(f"Catalog     : {project['databricks']['catalog']}")
    print(f"Sources     : {len(sources)}")

    print("\nBANKING SOURCE SYSTEMS")
    print()

    for source in sources:
        print(f"[PASS] {source['name']} — {source['ingestion_type']}")
        print()

    print("ALL CONFIGURATION CHECKS PASSED")


if __name__ == "__main__":
    try:
        main()
    except ConfigurationError as error:
        print(f"[FAIL] {error}")
        raise SystemExit(1)
