import json
import re
import urllib.request
from html.parser import HTMLParser

import os
import sys
# ../../utilities
sys.path.append(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "utilities"))
from paths import OUTPUTS_DIR

URL = "https://ggweather.com/enso/roni.htm"
OUTPUT_PATH = os.path.join(OUTPUTS_DIR, "enso-seasons.json")

STRENGTHS = {"W": "Weak", "M": "Moderate", "S": "Strong", "VS": "Very Strong"}
TYPES = {"E": "El Niño", "L": "La Niña"}


class RowParser(HTMLParser):
    """Collects the text of every <td> in every <tr> on the page."""
    def __init__(self):
        super().__init__()
        self.rows, self.row, self.cell = [], None, None

    def handle_starttag(self, tag, attrs):
        if tag == "tr":
            self.row = []
        elif tag == "td" and self.row is not None:
            self.cell = ""

    def handle_endtag(self, tag):
        if tag == "td" and self.cell is not None:
            self.row.append(self.cell.strip())
            self.cell = None
        elif tag == "tr" and self.row is not None:
            self.rows.append(self.row)
            self.row = None

    def handle_data(self, data):
        if self.cell is not None:
            self.cell += data


def parse_code(code):
    if code is None:
        return {"strength": None, "phase": None}
    return {"strength": STRENGTHS[code[:-1]], "phase": TYPES[code[-1]]}


def scrape_enso():
    # ponytail: the site blocks the default Python user agent (406)
    request = urllib.request.Request(URL, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(request) as response:
        html = response.read().decode("latin-1")

    parser = RowParser()
    parser.feed(html)

    # ponytail: match data rows by their "YYYY-YYYY" season cell instead of a CSS selector
    seasons = {}
    for row in parser.rows:
        if len(row) < 2 or not re.fullmatch(r"\d{4}-\d{4}", row[1]):
            continue
        code = row[0].replace("\xa0", "") or None
        seasons[row[1][:5] + row[1][-2:]] = {"code": code, **parse_code(code)}

    with open(OUTPUT_PATH, "w", encoding="utf-8") as file:
        json.dump(seasons, file, indent=2, ensure_ascii=False)
    print(f"Wrote {len(seasons)} seasons to {OUTPUT_PATH}")


if __name__ == "__main__":
    scrape_enso()
