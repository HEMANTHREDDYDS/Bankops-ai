
import importlib
import platform
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent

REQUIRED_PACKAGES = [
    "pandas",
    "numpy",
    "faker",
    "yaml",
    "dotenv",
    "pydantic",
    "pytest",
]

REQUIRED_DIRECTORIES = [
    "architecture",
    "configs",
    "data_generator",
    "databricks",
    "observability",
    "agents",
    "mcp_server",
    "incident_memory",
    "runbooks",
    "chaos_engine",
    "security",
    "backend",
    "frontend",
    "tests",
    "deployment",
    "docs",
]

print("=" * 60)
print("BANKOPS AI - ENVIRONMENT VALIDATION")
print("=" * 60)

print(f"Python version : {platform.python_version()}")
print(f"Operating OS   : {platform.system()}")
print(f"Architecture   : {platform.machine()}")
print(f"Project path   : {ROOT}")
print(f"Virtual env    : {sys.prefix != sys.base_prefix}")

disk = shutil.disk_usage(ROOT)
print(f"Free disk space: {disk.free / (1024 ** 3):.2f} GB")

failures = []

print("\nPACKAGE VALIDATION")
print("-" * 60)

for package in REQUIRED_PACKAGES:
    try:
        importlib.import_module(package)
        print(f"[PASS] {package}")
    except ImportError:
        print(f"[FAIL] {package}")
        failures.append(f"Missing package: {package}")

print("\nDIRECTORY VALIDATION")
print("-" * 60)

for directory in REQUIRED_DIRECTORIES:
    if (ROOT / directory).is_dir():
        print(f"[PASS] {directory}")
    else:
        print(f"[FAIL] {directory}")
        failures.append(f"Missing directory: {directory}")

if sys.prefix == sys.base_prefix:
    failures.append("Virtual environment is not active")

print("\n" + "=" * 60)

if failures:
    print("ENVIRONMENT VALIDATION FAILED")

    for failure in failures:
        print(f" - {failure}")

    sys.exit(1)

print("ALL ENVIRONMENT CHECKS PASSED")
print("BANKOPS AI FOUNDATION IS READY")
print("=" * 60)
