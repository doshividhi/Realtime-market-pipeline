"""Download real BTC/USD 1-minute candles (Bitstamp, Jan 2025 to now, about 1M rows, ~58 MB).

Source: https://github.com/ff137/bitstamp-btcusd-minute-data (MIT licence), updated daily.
"""

import urllib.request
from pathlib import Path

URL = (
    "https://raw.githubusercontent.com/ff137/bitstamp-btcusd-minute-data/main/"
    "data/updates/btcusd_bitstamp_1min_latest.csv"
)
OUT = Path(__file__).resolve().parent.parent / "data" / "history" / "btcusd_bitstamp_1min_latest.csv"

if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    print(f"downloading {URL}")
    urllib.request.urlretrieve(URL, OUT)
    print(f"saved {OUT} ({OUT.stat().st_size / 1e6:.0f} MB)")
