"""Download past data for every feed and save it as one file per day.
Run from the project folder, for example:
    python -m src.download_history --start 2026-12-14 --end 2026-12-20"""

import argparse
import time
from datetime import date, timedelta

from src import fetch_grid_frequency
from src.config import SECONDS_BETWEEN_REQUESTS


def download_history(start_day, end_day):
    """Download every full day from start_day to end_day (both included)."""
    day = start_day
    while day <= end_day:
        print(f"--- {day} ---")

        # Grid frequency: fetch the whole day in pieces, then save it
        frequency = fetch_grid_frequency.fetch_day(day)
        if frequency is None:
            print(f"No frequency data saved for {day}, skipping it")
        else:
            fetch_grid_frequency.save_raw_data(freq_data=frequency, date=str(day))

        # Public power will be added here, once its response shape is confirmed.

        # Move on to the next day, pausing first for the rate limit
        day += timedelta(days=1)
        if day <= end_day:
            time.sleep(SECONDS_BETWEEN_REQUESTS)


def main():
    # Read --start and --end from the command line
    parser = argparse.ArgumentParser(description="Download past energy data.")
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