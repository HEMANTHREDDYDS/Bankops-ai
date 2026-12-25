"""Demonstrate reproducible banking data generation."""

from collections import Counter

from data_generator.context import GenerationContext


def main() -> None:

    context = GenerationContext()

    print("=" * 60)
    print("BANKOPS AI - GENERATION CONTEXT")
    print("=" * 60)

    print("Seed:", context.seed)
    print("Currency:", context.currency)
    print("History start:", context.history_start)
    print("Reference time:", context.reference_timestamp)

    print("\nSYNTHETIC CUSTOMER SAMPLES")

    for index in range(1, 6):
        customer_id = context.make_id("CUS", index)

        print(
            customer_id,
            context.faker.name(),
            context.weighted_choice("customer_segment"),
            context.weighted_choice("customer_risk"),
        )

    print("\nTRANSACTION AMOUNT SAMPLES")

    for _ in range(5):
        amount = context.random_money(
            median_pence=5000,
            sigma=0.9,
        )

        timestamp = context.random_timestamp()

        print(
            f"GBP {amount / 100:,.2f}",
            timestamp.isoformat(),
        )

    print("\nDISTRIBUTION EXPERIMENT")

    samples = Counter(context.weighted_choice("transaction_type") for _ in range(10000))

    for category, count in samples.most_common():
        print(f"{category:15s} {count:5d} {count / 10000:.2%}")

    print("\nREPRODUCIBILITY EXPERIMENT")

    first = GenerationContext()
    second = GenerationContext()

    first_values = [first.random_money(5000) for _ in range(100)]

    second_values = [second.random_money(5000) for _ in range(100)]

    assert first_values == second_values

    assert first.faker.name() == second.faker.name()

    assert first.random_timestamp() == second.random_timestamp()

    print("[PASS] NumPy generation reproducible")
    print("[PASS] Faker generation reproducible")
    print("[PASS] Timestamp generation reproducible")

    print("\n[PASS] Generation context validated")


if __name__ == "__main__":
    main()
