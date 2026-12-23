from pathlib import Path

# Base address of the Energy-Charts API (Fraunhofer ISE)
BASE_URL = "http://api.energy-charts.info"

# How long to wait for the API to respond (in seconds) before giving up
REQUEST_TIMEOUT = 10

# How many times to try a request, and how long to wait before the first retry
# (in seconds). The wait doubles after each failed attempt: 5, 10, 20, 40 seconds.
MAX_RETRIES = 5
RETRY_WAIT = 5

# The project folder (one level above this src/ folder)
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Where the downloaded frequency history is saved (one file per day)
RAW_DATA_PATH = PROJECT_ROOT / "data" / "history" / "frequency"