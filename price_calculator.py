import pandas as pd
import ast
from metal_price_fetcher import get_gold_prices_per_gram_usd

def extract_weights(details_str):
    try:
        if pd.isna(details_str):
            raise ValueError("Empty details string")

        details = ast.literal_eval(details_str)
        metal_weight = 0.0
        diamond_weight = 0.0
        diamond_source = "natural"

        specs = details.get("Specifications", {})
        for k, v in specs.items():
            if "weight" in k.lower():
                metal_weight = float(str(v).lower().replace("g", "").strip())

        stones = details.get("Stone(s)", {})
        if isinstance(stones, dict):
            ctw = stones.get("Carat Weight")
            if ctw:
                diamond_weight = float(str(ctw).split()[0])

        if "source" in details:
            diamond_source = details["source"]

        return {"metal_weight": metal_weight, "diamond_weight": diamond_weight, "diamond_source": diamond_source}
    except Exception:
        return {"metal_weight": 0.0, "diamond_weight": 0.0, "diamond_source": "natural"}

def calculate_retail_price(listing_id, gemgem_df, gold_karat=18, making_charge_per_g=20, markup_pct=15):
    row = gemgem_df[gemgem_df["listing_id"] == listing_id]
    if row.empty:
        return 0.0

    weights = extract_weights(row["details"].values[0])
    metal_weight = weights["metal_weight"]
    diamond_weight = weights["diamond_weight"]
    diamond_source = weights["diamond_source"]

    gold_prices = get_gold_prices_per_gram_usd()
    gold_price_per_g = gold_prices.get(str(gold_karat), gold_prices["18"])

    gold_weight = metal_weight if metal_weight > 0 else diamond_weight * 1.5
    gold_cost = gold_weight * gold_price_per_g
    making_charge = gold_weight * making_charge_per_g

    diamond_price = 400 if diamond_source.lower() == "lab" else 1500
    diamond_cost = diamond_weight * diamond_price

    base = gold_cost + making_charge + diamond_cost
    retail = base * (1 + markup_pct / 100)

    return round(retail, 2)
