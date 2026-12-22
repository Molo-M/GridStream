from pathlib import Path

BASE_URL = "http://api.energy-charts.info"

# How long to wait for the API to respond (in seconds) before giving up
REQUEST_TIMEOUT = 10

# How many times to try fetching data, and how long to wait between tries (in seconds)
MAX_RETRIES = 3
RETRY_WAIT = 2

# The project folder (one level above this src/ folder)
PROJECT_ROOT = Path(__file__).resolve().parent.parent

RAW_DATA_PATH = PROJECT_ROOT / "data" / "history" / "frequency"