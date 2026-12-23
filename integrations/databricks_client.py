
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError
from requests.exceptions import RequestException


def get_workspace_client(
    profile: str = "BANKOPS",
) -> WorkspaceClient:
    """Create an authenticated Databricks client."""
    return WorkspaceClient(profile=profile)


def check_connection() -> bool:
    """Validate Databricks workspace connectivity."""

    print("=" * 60)
    print("BANKOPS AI - DATABRICKS CONNECTIVITY")
    print("=" * 60)

    try:
        client = get_workspace_client()

        client.current_user.me()

        print("[PASS] Authentication successful")
        print("[PASS] Workspace connection established")

        catalogs = list(client.catalogs.list())

        print(f"\nAccessible catalogs: {len(catalogs)}")

        for catalog in catalogs:
            print(f" - {catalog.name}")

        print("\n[PASS] Unity Catalog connectivity")
        print("=" * 60)
        print("DATABRICKS CONNECTION SUCCESSFUL")
        print("=" * 60)

        return True

    except (DatabricksError, RequestException, ValueError, OSError) as error:
        print("[FAIL] Databricks connection failed")
        print(f"Error type: {type(error).__name__}")
        return False


if __name__ == "__main__":
    raise SystemExit(0 if check_connection() else 1)
