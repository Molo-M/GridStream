"""Shared code for calling the Energy-Charts API, with retries.
Every fetch_*.py file uses get_json(), so the retry rules live in one place."""

import time

import requests

from src.config import BASE_URL, MAX_RETRIES, REQUEST_TIMEOUT, RETRY_WAIT


def backoff_wait(attempt):
    """How long to wait after a failed attempt: 5, 10, 20, 40... seconds.
    The wait doubles each time, so a busy server gets more time to recover."""
    return RETRY_WAIT * 2 ** (attempt - 1)


def get_json(endpoint, params, label):
    """Call one API endpoint, for example "/v2/frequency", and return its JSON
    as a dictionary. Retries when the server is busy. Returns None if every
    attempt failed. label is a short name used in the messages."""
    url = f"{BASE_URL}{endpoint}"
    headers = {"accept": "application/json"}

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            # Ask the API for the data
            response = requests.get(
                url, params=params, headers=headers, timeout=REQUEST_TIMEOUT
            )
            # Turn a bad status (4xx or 5xx) into an HTTPError
            response.raise_for_status()
            return response.json()

        except requests.exceptions.HTTPError as error:
            status = response.status_code
            # 429 (too many requests) and 5xx (server busy or broken) are usually
            # temporary, so they are worth retrying. Anything else (like 400 or
            # 404) means the request itself is wrong, so trying again won't help.
            if status != 429 and status < 500:
                print(f"Could not fetch {label}: {error}")
                return None
            print(f"Attempt {attempt} for {label} failed: {error}")
            # On 429 the API says how many seconds to wait (Retry-After).
            # Without that header, fall back to our own growing wait.
            wait = int(response.headers.get("Retry-After", backoff_wait(attempt)))

        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
        ) as error:
            # No answer at all (slow server or network problem): also worth retrying
            print(f"Attempt {attempt} for {label} failed: {error}")
            wait = backoff_wait(attempt)

        # Wait before the next attempt (not after the last one)
        if attempt < MAX_RETRIES:
            print(f"Waiting {wait} seconds before trying again")
            time.sleep(wait)

    print(f"Giving up on {label} after {MAX_RETRIES} attempts")
    return None