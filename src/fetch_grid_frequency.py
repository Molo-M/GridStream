import json
import time
from datetime import datetime, timezone

import requests

from src.config import BASE_URL, MAX_RETRIES, RAW_DATA_PATH, REQUEST_TIMEOUT, RETRY_WAIT

# A full UTC day has 24 x 60 x 60 seconds, so 86,400 one-second values
SECONDS_PER_DAY = 86_400


def backoff_wait(attempt):
    """How long to wait after a failed attempt: 5, 10, 20, 40... seconds.
    The wait doubles each time, so a busy server gets more time to recover."""
    return RETRY_WAIT * 2 ** (attempt - 1)


def get_grid_frequency(start, end, region="DE-Freiburg"):
    """Fetch 1-second grid frequency (Hz) for Continental Europe, measured
    at Fraunhofer ISE in Freiburg. start and end are ISO times in UTC,
    for example "2026-12-22T08:00:00Z". The API includes the end time and
    allows at most 3 days per request. Returns the API's response as a
    dictionary, or None if every attempt failed."""
    url = f"{BASE_URL}/v2/frequency"
    params = {"region": region, "start": start, "end": end}
    headers = {"accept": "application/json"}

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            # Ask the API for the data
            response = requests.get(
                url, params=params, headers=headers, timeout=REQUEST_TIMEOUT
            )
            # Turn a bad status (4xx or 5xx) into an HTTPError
            response.raise_for_status()
            freq_data = response.json()
            print(
                f"Fetched frequency data from {freq_data.get('available_from')} "
                f"to {freq_data.get('available_until')}"
            )
            return freq_data

        except requests.exceptions.HTTPError as error:
            status = response.status_code
            # 429 (too many requests) and 5xx (server busy or broken) are usually
            # temporary, so they are worth retrying. Anything else (like 400 or
            # 404) means the request itself is wrong, so trying again won't help.
            if status != 429 and status < 500:
                print(f"Could not fetch grid frequency: {error}")
                return None
            print(f"Attempt {attempt} failed: {error}")
            # On 429 the API says how many seconds to wait (Retry-After).
            # Without that header, fall back to our own growing wait.
            wait = int(response.headers.get("Retry-After", backoff_wait(attempt)))

        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
        ) as error:
            # No answer at all (slow server or network problem): also worth retrying
            print(f"Attempt {attempt} failed: {error}")
            wait = backoff_wait(attempt)

        # Wait before the next attempt (not after the last one)
        if attempt < MAX_RETRIES:
            print(f"Waiting {wait} seconds before trying again")
            time.sleep(wait)

    print(f"Giving up on grid frequency after {MAX_RETRIES} attempts")
    return None


def save_raw_data(freq_data, date, path=RAW_DATA_PATH):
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