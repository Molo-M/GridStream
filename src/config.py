from pathlib import Path

# Base address of the Energy-Charts API (Fraunhofer ISE)
BASE_URL = "http://api.energy-charts.info"

# How long to wait for the API to respond (in seconds) before giving up
REQUEST_TIMEOUT = 10

# How many times to try a request, and how long to wait before the first retry
# (in seconds). The wait doubles after each failed attempt: 5, 10, 20, 40 seconds.
MAX_RETRIES = 5
RETRY_WAIT = 5

# The API allows about 2 requests a minute per endpoint (fewer when it is busy),
# so wait 30 seconds between requests.
SECONDS_BETWEEN_REQUESTS = 30

# The project folder (one level above this src/ folder)
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Downloaded history, one folder per data feed and one file per day
HISTORY_PATH = PROJECT_ROOT / "data" / "history"
FREQUENCY_DATA_PATH = HISTORY_PATH / "frequency"
PUBLIC_POWER_DATA_PATH = HISTORY_PATH / "public_power"