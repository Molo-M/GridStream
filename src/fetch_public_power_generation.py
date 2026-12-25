"""Public power generation: net electricity production in Germany (MW),
per production type, every 15 minutes.

For now this file only fetches data and shows its shape. Saving it comes
next, once we have seen what a real response looks like."""

import json

from src import api_client


def get_public_power(start, end, country="de"):
    """Fetch public net electricity production (MW) per production type.
    start and end are ISO times in UTC, for example "2026-12-20T00:00:00Z";
    the end time is included. Returns the API's response as a dictionary,
    or None if every attempt failed."""
    params = {"country": country, "start": start, "end": end}
    power_data = api_client.get_json("/v2/public_power", params, "public power")
    if power_data is not None:
        print(
            f"Fetched public power data from {power_data.get('available_from')} "
            f"to {power_data.get('available_until')}"
        )
    return power_data


def main():
    """Test run: fetch one hour of a finished day and print the shape of the
    response, so we know how to save it."""
    data = get_public_power(start="2026-12-20T00:00:00Z", end="2026-12-20T00:59:59Z")
    if data is None:
        print("No data fetched")
        return

    # The top-level fields of the response
    print("\nTop-level fields:", list(data.keys()))

    # "series" says what each key inside "values" means (one per production type)
    print("\nSeries:")
    print(json.dumps(data.get("series"), indent=2, ensure_ascii=False))

    # The first two data points: one timestamp and its values
    print("\nFirst two data points:")
    print(json.dumps((data.get("data") or [])[:2], indent=2, ensure_ascii=False))


# Only runs when you start this file directly, not when another file imports it
if __name__ == "__main__":
    main()