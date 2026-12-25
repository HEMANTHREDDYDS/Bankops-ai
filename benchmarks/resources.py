"""Resource inspection and benchmark safety checks."""

import platform
import shutil
import subprocess

MINIMUM_RAM_GIB = {
    "development": 2,
    "integration": 4,
    "performance": 12,
    "scale": 16,
}


def physical_memory_gib() -> float:
    """Inspect physical memory on macOS or Linux."""

    if platform.system() == "Darwin":
        result = subprocess.check_output(
            ["sysctl", "-n", "hw.memsize"],
            text=True,
        )

        return int(result.strip()) / 1024**3

    if platform.system() == "Linux":
        with open(
            "/proc/meminfo",
            encoding="utf-8",
        ) as stream:
            for line in stream:
                if line.startswith("MemTotal:"):
                    return int(line.split()[1]) / 1024**2

    raise RuntimeError("Unable to inspect physical memory")


def validate_resources(
    profile: str,
    include_export: bool = False,
    repetitions: int = 1,
) -> dict:
    """Apply conservative resource requirements."""

    if profile not in MINIMUM_RAM_GIB:
        raise ValueError("Unknown benchmark profile")

    ram = physical_memory_gib()
    free_disk = shutil.disk_usage(".").free / 1024**3

    minimum_ram = MINIMUM_RAM_GIB[profile]

    if include_export and profile in {"performance", "scale"}:
        minimum_ram *= 1.5

    minimum_disk = max(
        2,
        repetitions
        * {
            "development": 0.02,
            "integration": 0.2,
            "performance": 1,
            "scale": 2,
        }[profile],
    )

    if ram < minimum_ram:
        raise RuntimeError(
            f"Insufficient physical RAM: "
            f"{ram:.2f} GiB available capacity; "
            f"{minimum_ram:.2f} GiB required by policy"
        )

    if free_disk < minimum_disk:
        raise RuntimeError("Insufficient free disk space")

    return {
        "physical_ram_gib": round(ram, 2),
        "free_disk_gib": round(free_disk, 2),
        "minimum_ram_gib": minimum_ram,
        "minimum_disk_gib": minimum_disk,
        "status": "PASS",
    }
