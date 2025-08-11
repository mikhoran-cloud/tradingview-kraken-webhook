import requests
import json

def fetch_kraken_asset_pairs():
    url = "https://api.kraken.com/0/public/AssetPairs"
    response = requests.get(url)
    data = response.json()

    if data.get("error"):
        print("Error fetching asset pairs:", data["error"])
        return

    pairs = data.get("result", {})
    print(f"Total asset pairs found: {len(pairs)}\n")

    # Print all pair names and their alt names (if any)
    for pair_name, details in pairs.items():
        altname = details.get("altname", "")
        base = details.get("base", "")
        quote = details.get("quote", "")
        print(f"Pair: {pair_name} | Altname: {altname} | Base: {base} | Quote: {quote}")

if __name__ == "__main__":
    fetch_kraken_asset_pairs()
