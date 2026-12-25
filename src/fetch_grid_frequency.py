"""Grid frequency: fetch it from the API and save it as one file per day."""

import json
import time
from datetime import datetime, timezone

from src import api_client
from src.config import FREQUENCY_DATA_PATH, SECONDS_BETWEEN_REQUESTS

# A full UTC day has 24 x 60 x 60 seconds, so 86,400 one-second values
SECONDS_PER_DAY = 86_400

# A whole day in one request can be too much for the API, so each day is
# fetched in four 6-hour pieces (UTC). Each piece ends one second before the
# next one starts, so no second is fetched twice. 4 x 21,600 = 86,400 values.
PIECES = [
    ("00:00:00", "05:59:59"),
    ("06:00:00", "11:59:59"),
    ("12:00:00", "17:59:59"),
    ("18:00:00", "23:59:59"),
]


def get_grid_frequency(start, end, region="DE-Freiburg"):
    """Fetch 1-second grid frequency (Hz) for Continental Europe, measured
    at Fraunhofer ISE in Freiburg. start and end are ISO times in UTC,
    for example "2026-12-22T08:00:00Z". The API includes the end time and
    allows at most 3 days per request. Returns the API's response as a
    dictionary, or None if every attempt failed."""
    params = {"region": region, "start": start, "end": end}
    freq_data = api_client.get_json("/v2/frequency", params, "grid frequency")
    if freq_data is not None:
        print(
            f"Fetched frequency data from {freq_data.get('available_from')} "
            f"to {freq_data.get('available_until')}"
        )
    return freq_data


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

        # Ask the API for this 6-hour piece
        response = get_grid_frequency(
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
    day_data = dict(last_response)  # a copy, so the original stays unchanged
    day_data["data"] = all_records
    # "available_from" came from the last piece, so set it to midnight,
    # the true start of the day
    day_data["available_from"] = f"{day}T00:00:00+00:00"
    return day_data


def save_raw_data(freq_data, date, path=FREQUENCY_DATA_PATH):
    """Save one day of frequency values as JSON Lines (one value per line),
    plus a small .meta.json file saying when and what was downloaded."""
    records = freq_data.get("data") or []
    # Create data/history/frequency/ if it doesn't exist yet
    path.mkdir(parents=True, exist_ok=True)

    # Write one line per second: {"timestamp": ..., "frequency": ...}
    data_path = path / f"{date}.jsonl"
    with open(data_path, "w", encoding="utf-8") as file:
        for record in records:
            line = {
                "timestamp": record["timestamp"],
                "frequency": record["values"]["frequency"],
            }
            file.write(json.dumps(line) + "\n")

    # Information about the download, kept apart from the measurements so
    # every line in the .jsonl file has the same shape
    meta = {
        "downloaded_at": datetime.now(timezone.utc).isoformat(),
        "region": freq_data.get("attributes", {}).get("region"),
        "available_from": freq_data.get("available_from"),
        "available_until": freq_data.get("available_until"),
        "values": len(records),
        # How many one-second values the API did not have for this day
        "missing_seconds": SECONDS_PER_DAY - len(records),
        "license": freq_data.get("license"),
    }
    with open(path / f"{date}.meta.json", "w", encoding="utf-8") as file:
        json.dump(meta, file, indent=2)

    print(
        f"Saved {len(records)} values to {data_path} "
        f"({meta['missing_seconds']} missing)"
    )