from src.consumer.geo_enrichment import ContinentEnricher


def main():
    enricher = ContinentEnricher()

    test_cases = [
        ("Tehran", 51.3890, 35.6892, "Asia"),
        ("Paris", 2.3522, 48.8566, "Europe"),
        ("New York", -74.0060, 40.7128, "North America"),
        ("Cairo", 31.2357, 30.0444, "Africa"),
        ("Sydney", 151.2093, -33.8688, "Oceania"),
        ("Sao Paulo", -46.6333, -23.5505, "South America"),
        ("Antarctica", 0, -85, "Antarctica"),
        ("Open Ocean", -140, 0, "Unknown"),
        ("Invalid coordinates", 200, 100, "Unknown"),
    ]

    passed = 0

    for name, lon, lat, expected in test_cases:
        actual = enricher.get_continent(lon, lat)
        status = "PASS" if actual == expected else "FAIL"

        print(f"{status}: {name:20} Expected={expected:15} Actual={actual}")

        if actual == expected:
            passed += 1

    print(f"\nResults: {passed}/{len(test_cases)} passed")


if __name__ == "__main__":
    main()
