import requests
import csv
from datetime import datetime, timezone
import time
import os

# Symbols to backfill
symbols = ["XRPCAD", "ETHCAD", "BTCCAD"]

# Kraken API pairs map
kraken_symbol_map = {
    "XRPCAD": "XXRPZCAD",
    "ETHCAD": "XETHZCAD",
    "BTCCAD": "XXBTZCAD"
}

api_url = "https://api.kraken.com/0/public/OHLC"

def fetch_ohlc(pair, since=None):
    params = {
        "pair": pair,
        "interval": 1440  # 1 day in minutes
    }
    if since:
        params["since"] = since
    response = requests.get(api_url, params=params)
    data = response.json()
    if data.get("error"):
        print(f"Error fetching OHLC for {pair}: {data['error']}")
        return None
    return data.get("result", {})

def backfill_price_history(symbol, kraken_pair):
    print(f"Backfilling price history for {symbol} ({kraken_pair})...")
    ohlc_data = fetch_ohlc(kraken_pair)
    if not ohlc_data or kraken_pair not in ohlc_data:
        print(f"No OHLC data for {kraken_pair}")
        return

    rows = []
    for entry in ohlc_data[kraken_pair]:
        # entry format: [time, open, high, low, close, vwap, volume, count]
        timestamp = int(entry[0])
        date = datetime.fromtimestamp(timestamp, tz=timezone.utc).strftime("%Y-%m-%d")
        close_price = float(entry[4])
        rows.append([date, close_price])

    filename = f"{symbol}_history.csv"
    with open(filename, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerows(rows)

    print(f"Saved {len(rows)} rows to {filename}")

def main():
    for symbol in symbols:
        kraken_pair = kraken_symbol_map.get(symbol, symbol)
        backfill_price_history(symbol, kraken_pair)
        time.sleep(1)  # rate-limit

if __name__ == "__main__":
    main()
