import time
import json
import requests
from datetime import datetime, timezone
from src.config import BASE_URL, MAX_RETRIES, REQUEST_TIMEOUT, RETRY_WAIT, RAW_DATA_PATH


def get_grid_frequency(start, end, region="DE-Freiburg"):
    """Fetch 1-second grid frequency (Hz) for Continental Europe, measured
    at Fraunhofer ISE in Freiburg. start and end are ISO times,
    for example "2026-12-22T08:00Z"."""
    url = f"{BASE_URL}/v2/frequency"
    params = {"region": region, "start": start, "end": end}
    headers = {"accept": "application/json"}

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = requests.get(
                url, params=params, headers=headers, timeout=REQUEST_TIMEOUT
            )
            # Raise an error if the API returned a bad status
            response.raise_for_status()
            freq_data = response.json()
            print(f"Fetched frequency data from {freq_data.get("available_from")} to {freq_data.get("available_until")}")
            return freq_data

        except requests.exceptions.HTTPError as error:
            status = response.status_code
            # 429 (too many requests) and 5xx (server errors) are worth retrying.
            if status != 429 and status < 500:
                print(f"Could not fetch grid frequency: {error}")
                return None
            print(f"Attempt {attempt} failed: {error}")
            # On 429 the API says how long to wait, in seconds.
            wait = int(response.headers.get("Retry-After", RETRY_WAIT))

        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as error:
            print(f"Attempt {attempt} failed: {error}")
            wait = RETRY_WAIT

        if attempt < MAX_RETRIES:
            time.sleep(wait)

    print(f"Giving up on grid frequency after {MAX_RETRIES} attempts")
    return None

def save_raw_data(freq_data, date, path=RAW_DATA_PATH):
    """Extract the frequency data from the dictionary and save it to a JSON file.
    'Generated at' will also be attached to the data point."""

    # Get the actual grid frequency data and the time we received the data
    data = freq_data.get("data")
    # Used 'insert' instead of 'append' to append the time_received to position '0'
    data.insert(0, {"time_received" : datetime.now(timezone.utc).isoformat()})

    # Create file path
    save_path = path / f"{date}.jsonl"
    save_path.parent.mkdir(parents=True, exist_ok=True)

    # Save grid frequency data to our file path 
    with open(save_path, "w", encoding="utf-8") as file:
        json.dump(data, file, indent=2)
    print(f"Saved raw data to {save_path}")