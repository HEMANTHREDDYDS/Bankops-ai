"""Demonstrate synthetic branch generation."""

from collections import Counter

from data_generator.context import GenerationContext
from data_generator.generators.branches import generate_branches
from validation.referential_integrity import validate_integrity


def main() -> None:

    context = GenerationContext()

    branches = generate_branches(context)

    records = [branch.model_dump(mode="json") for branch in branches]

    print("=" * 60)
    print("BANKOPS AI - BRANCH GENERATION")
    print("=" * 60)

    print("\nSAMPLE BRANCHES")

    for branch in branches[:5]:
        print(
            branch.branch_id,
            branch.branch_name,
            branch.status,
        )

    print("\nGEOGRAPHICAL DISTRIBUTION")

    cities = Counter(branch.city for branch in branches)

    for city, count in sorted(cities.items()):
        print(f"{city:20s} {count}")

    print("\nDATASET SUMMARY")

    print("Total branches:", len(branches))
    print("Unique cities:", len(cities))
    print(
        "Unique branch IDs:",
        len({branch.branch_id for branch in branches}),
    )

    print(
        "Active branches:",
        sum(branch.status == "ACTIVE" for branch in branches),
    )

    report = validate_integrity({"branches": records})

    print("\nINTEGRITY VALIDATION")

    print("Status:", report["status"])
    print("Total issues:", report["total_issues"])

    assert report["status"] == "PASS"

    first = generate_branches(GenerationContext())
    second = generate_branches(GenerationContext())

    assert first == second

    print("[PASS] Branch generation reproducible")
    print("[PASS] Branch integrity validated")
    print("[PASS] Branch generation completed")


if __name__ == "__main__":
    main()
