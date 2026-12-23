import argparse
import time
from datetime import date, timedelta

from src import fetch_grid_frequency

# The API allows about 2 requests a minute (fewer when it is busy),
# so wait 30 seconds between requests.
SECONDS_BETWEEN_REQUESTS = 30

# A whole day in one request can be too much for the API, so each day is
# fetched in four 6-hour pieces (UTC). Each piece ends one second before the
# next one starts, so no second is fetched twice. 4 x 21,600 = 86,400 values.
PIECES = [
    ("00:00:00", "05:59:59"),
    ("06:00:00", "11:59:59"),
    ("12:00:00", "17:59:59"),
    ("18:00:00", "23:59:59"),
]


def fetch_day(day):
    """Fetch one full UTC day, piece by piece, and join the pieces.
    Returns the API response shape with the whole day in "data",
    or None if any piece failed (a half day is not saved)."""
    all_records = []
    last_response = None

    for number, (start_time, end_time) in enumerate(PIECES):
        # Pause before every piece except the first, to stay under the rate limit
        if number > 0:
            time.sleep(SECONDS_BETWEEN_REQUESTS)

        # Make api call to get grid frequency data 
        response = fetch_grid_frequency.get_grid_frequency(
            start=f"{day}T{start_time}Z", end=f"{day}T{end_time}Z"
        )
        if response is None:
            print(f"Piece {start_time}-{end_time} of {day} failed")
            return None

        # Add this piece's values to the day
        all_records.extend(response.get("data") or [])
        last_response = response

    # Build one response for the whole day: keep the other fields (licence,
    # region, unit...) from the last piece, but with all the day's values
    day_data = dict(last_response) # Makes a copy of the last_response
    day_data["data"] = all_records
    # "available_from" also came from the last piece, so this sets it to midnight, the true start of the day
    day_data["available_from"] = f"{day}T00:00:00+00:00"
    return day_data


def download_history(start_day, end_day):
    """Download every full day from start_day to end_day (both included)."""
    day = start_day
    while day <= end_day:
        print(f"--- {day} ---")
        data = fetch_day(day)
        if data is None:
            print(f"No data saved for {day}, skipping it")
        else:
            # Save data from api to file 
            fetch_grid_frequency.save_raw_data(freq_data=data, date=str(day))

        # Move on to the next day, pausing first for the rate limit
        day += timedelta(days=1)
        if day <= end_day:
            time.sleep(SECONDS_BETWEEN_REQUESTS)


def main():
    # Read --start and --end from the command line
    parser = argparse.ArgumentParser(description="Download past grid frequency data.")
    parser.add_argument("--start", required=True, help="first day, e.g. 2026-12-14")
    parser.add_argument("--end", required=True, help="last day, e.g. 2026-12-20")
    args = parser.parse_args()

    start_day = date.fromisoformat(args.start)
    end_day = date.fromisoformat(args.end)

    # Only finished days, so the saved files never change (replay must be
    # repeatable), and the range must make sense
    if end_day >= date.today():
        parser.error("--end must be a finished day (yesterday or earlier)")
    if start_day > end_day:
        parser.error("--start must be on or before --end")

    download_history(start_day, end_day)


if __name__ == "__main__":
    main()