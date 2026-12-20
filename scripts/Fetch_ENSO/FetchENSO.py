import json
from datetime import datetime
import urllib.error
import urllib.request

import os
import sys
# ../../utilities
sys.path.append(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "utilities"))
from paths import ENSO_DIR

URL = "https://enso.meteos.in/enso-seasons.json"
OUTPUT_PATH = os.path.join(ENSO_DIR, "enso-seasons.json")


def fetch_enso():
    print(f"\n\n{datetime.now().astimezone().isoformat(timespec='seconds')}\nSCRIPT: FETCH ENSO --------------------\n")
    try:
        with urllib.request.urlopen(URL, timeout=30) as response:
            body = response.read()
        print("ENSO - Data fetched")
    except (urllib.error.URLError, TimeoutError) as e:
        raise RuntimeError(f"ENSO - Site not reachable: {URL} ({e}). Existing {OUTPUT_PATH} left unchanged.") from e

    try:
        seasons = json.loads(body)["seasons"]
    except (json.JSONDecodeError, KeyError, TypeError) as e:
        raise RuntimeError(f"ENSO - Unexpected response from {URL} ({e}). Existing {OUTPUT_PATH} left unchanged.") from e

    if not seasons:
        raise RuntimeError(f"ENSO - No seasons found in {URL}. Existing {OUTPUT_PATH} left unchanged.")

    # Write to a temporary file first, so a failed write can't leave a half-written JSON
    temp_path = OUTPUT_PATH + ".tmp"
    os.makedirs(ENSO_DIR, exist_ok=True)
    with open(temp_path, "wb") as file:
        file.write(body)
    os.replace(temp_path, OUTPUT_PATH)
    print(f"JSON - ENSO - File written ({len(seasons)} seasons)")


if __name__ == "__main__":
    try:
        fetch_enso()
    except RuntimeError as e:
        print(f"{e}\nENSO - Continuing with the saved ENSO data")
