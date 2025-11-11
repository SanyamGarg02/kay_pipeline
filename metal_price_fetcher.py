import requests
import os
import json
from datetime import datetime

API_KEY = "c795e0a0c6cd5e35e87503158dfea123"
CACHE_FILE = "cached_metal_prices.json"

def fetch_gold_price_from_api():
    url = f"https://api.metalpriceapi.com/v1/latest?api_key={API_KEY}&base=USD&currencies=XAU"
    response = requests.get(url, timeout=10)
    data = response.json()
    if "rates" not in data or "XAU" not in data["rates"]:
        raise ValueError("Invalid API response")
    return data["rates"]["XAU"]

def get_gold_prices_per_gram_usd():
    """Returns dict of {karat: price_per_gram_usd} with caching (weekly)."""
    if os.path.exists(CACHE_FILE):
        with open(CACHE_FILE, "r") as f:
            cache = json.load(f)
            if cache["date"] == datetime.today().strftime("%Y-%W"):
                return cache["prices"]

    xau_per_usd = fetch_gold_price_from_api()
    usd_per_xau = 1 / xau_per_usd
    usd_per_gram_24k = usd_per_xau / 31.1035

    karats = [24, 22, 18, 14, 10]
    prices = {str(k): round(usd_per_gram_24k * (k / 24), 2) for k in karats}

    with open(CACHE_FILE, "w") as f:
        json.dump({
            "date": datetime.today().strftime("%Y-%W"),
            "prices": prices
        }, f)

    return prices
