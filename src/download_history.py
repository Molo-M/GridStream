from src import fetch_grid_frequency


def download_history():
    # fetch grid frequency data from api and save it to json file.
    data = fetch_grid_frequency.get_grid_frequency(start="2026-12-22", end="2026-12-22")
    if data is None:
        print("No data fetched")
        return
    fetch_grid_frequency.save_raw_data(freq_data=data, date="2026-12-22")


if __name__ == "__main__":
    download_history()