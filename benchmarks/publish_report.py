"""Publish measured scalability evidence as Markdown."""

import json
from pathlib import Path

SOURCE = Path("reports/benchmarks/scalability_report.json")

DESTINATION = Path("docs/performance_benchmarks.md")


def publish_report() -> None:
    report = json.loads(SOURCE.read_text(encoding="utf-8"))

    if report["quality_status"] != "PASS":
        raise ValueError("Benchmark quality gate failed")

    if report["profiles_tested"] != 4:
        raise ValueError("All four profiles are required")

    if not report["million_transaction_milestone"]:
        raise ValueError("Million-transaction milestone missing")

    lines = [
        "# BankOps AI - Performance and Scalability",
        "",
        "## Benchmark methodology",
        "",
        "Benchmarks use synthetic banking data,",
        "isolated Python worker processes and",
        "a reproducible generation configuration.",
        "",
        "Hardware: macOS ARM64, 32 GiB physical RAM.",
        "Python: 3.11.",
        "",
        "All reported profiles exclude file export",
        "and Databricks upload operations.",
        "",
        "Development and integration use three runs.",
        "Performance and scale use one run each.",
        "",
        "## Measured results",
        "",
        (
            "| Profile | Transactions | Total records | "
            "Generation (s) | Validation (s) | "
            "Total (s) | Peak RAM (MiB) | Quality |"
        ),
        "|---|---:|---:|---:|---:|---:|---:|---|",
    ]

    for result in report["profiles"]:
        lines.append(
            f"| {result['profile']} "
            f"| {result['transactions']:,} "
            f"| {result['total_records']:,} "
            f"| {result['generation_seconds']:.3f} "
            f"| {result['validation_seconds']:.3f} "
            f"| {result['elapsed_seconds']:.3f} "
            f"| {result['peak_memory_mib']:,.2f} "
            f"| {result['quality_status']} |"
        )

    lines.extend(
        [
            "",
            "## Scaling analysis",
            "",
            (
                "| Transition | Record growth | "
                "Generation growth | Validation growth | "
                "Memory growth | Generation exponent |"
            ),
            "|---|---:|---:|---:|---:|---:|",
        ]
    )

    for comparison in report["comparisons"]:
        transition = f"{comparison['from_profile']} to {comparison['to_profile']}"

        lines.append(
            f"| {transition} "
            f"| {comparison['record_growth']:.4f} "
            f"| {comparison['generation_growth']:.4f} "
            f"| {comparison['validation_growth']:.4f} "
            f"| {comparison['memory_growth']:.4f} "
            f"| {comparison['generation_exponent']:.4f} |"
        )

    largest = max(
        report["profiles"],
        key=lambda item: item["total_records"],
    )

    lines.extend(
        [
            "",
            "## Verified milestone",
            "",
            f"- Total records: {largest['total_records']:,}",
            f"- Transactions: {largest['transactions']:,}",
            f"- Total runtime: {largest['elapsed_seconds']:.3f}s",
            (
                "- Generation throughput: "
                f"{largest['generation_throughput']:,.2f} records/s"
            ),
            f"- Peak RAM: {largest['peak_memory_mib']:,.2f} MiB",
            f"- Quality status: {largest['quality_status']}",
            "",
            "## Reproduce the benchmarks",
            "",
            "```bash",
            "python -m benchmarks.run --profile development --repetitions 3",
            "python -m benchmarks.run --profile integration --repetitions 3",
            "python -m benchmarks.run --profile performance --repetitions 1",
            "python -m benchmarks.run --profile scale --repetitions 1",
            "python -m benchmarks.analyse",
            "python -m benchmarks.publish_report",
            "```",
            "",
            "Large profiles require sufficient memory",
            "and must be selected explicitly.",
            "",
            "## Limitations",
            "",
            "- Results measure local Python processing.",
            "- Distributed Spark performance is not measured.",
            "- File export and cloud transfer are excluded.",
            "- Large profiles have one measured repetition.",
            "- Empirical scaling is not proof of Big-O complexity.",
            "- All banking records are synthetic.",
            "",
        ]
    )

    DESTINATION.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    DESTINATION.write_text(
        "\n".join(lines),
        encoding="utf-8",
    )

    print(f"[PASS] Published {DESTINATION}")


if __name__ == "__main__":
    publish_report()
