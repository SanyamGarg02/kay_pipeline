import os
import pandas as pd
import json
import re
import ast
import math
import streamlit as st
import requests
import matplotlib.pyplot as plt
from datetime import datetime
from sentence_transformers import SentenceTransformer
from elasticsearch import Elasticsearch
from typing import Any, Dict, Optional
from dotenv import load_dotenv

# ==============================
# CONFIG
# ==============================
load_dotenv()

MODEL_NAME = os.getenv("MODEL_NAME", "sentence-transformers/all-MiniLM-L6-v2")
INDEX_NAME = os.getenv("INDEX_NAME", "competitor_offers")
ES_HOST = os.getenv("ES_HOST", "https://localhost:9200")
ES_USER = os.getenv("ES_USER", "elastic")
ES_PASS = os.getenv("ES_PASSWORD")

if not ES_PASS:
    raise RuntimeError("Elasticsearch password not set. Please add ES_PASS to .env")

# ==============================
# METAL PRICE FETCHER
# ==============================
API_KEY = "c795e0a0c6cd5e35e87503158dfea123"
CACHE_FILE = "cached_metal_prices.json"

def fetch_gold_price_from_api():
    url = f"https://api.metalpriceapi.com/v1/latest?api_key={API_KEY}&base=USD&currencies=XAU"
    resp = requests.get(url, timeout=10)
    data = resp.json()
    return data["rates"]["XAU"]

def get_gold_prices_per_gram_usd():
    if os.path.exists(CACHE_FILE):
        with open(CACHE_FILE, "r") as f:
            cache = json.load(f)
            if cache["date"] == datetime.today().strftime("%Y-%W"):
                return cache["prices"]
    xau_per_usd = fetch_gold_price_from_api()
    usd_per_xau = 1 / xau_per_usd
    usd_per_g_24k = usd_per_xau / 31.1035
    karats = [24, 22, 18, 14, 10]
    prices = {f"{k}K": round(usd_per_g_24k * (k / 24), 2) for k in karats}
    with open(CACHE_FILE, "w") as f:
        json.dump({"date": datetime.today().strftime("%Y-%W"), "prices": prices}, f)
    return prices

# ==============================
# RETAIL PRICE CALCULATOR
# ==============================
def extract_weights(details_str):
    try:
        if pd.isna(details_str):
            raise ValueError("Empty details string")
        details = ast.literal_eval(details_str)
        metal_weight = 0.0
        diamond_weight = 0.0
        source_type = "natural"
        if "Specifications" in details and "Item Weight" in details["Specifications"]:
            weight_str = details["Specifications"]["Item Weight"]
            metal_weight = float(weight_str.lower().replace("g", "").strip())
        if "Stone(s)" in details:
            stone_info = details["Stone(s)"]
            if isinstance(stone_info, dict) and "Carat Weight" in stone_info:
                ctw_str = stone_info["Carat Weight"]
                diamond_weight = float(ctw_str.strip().split(" ")[0])
        if "source" in details:
            source_type = details["source"]
        return {"metal_weight": metal_weight, "diamond_weight": diamond_weight, "diamond_source": source_type}
    except Exception:
        return {"metal_weight": 0.0, "diamond_weight": 0.0, "diamond_source": "natural"}

def calculate_retail_price(listing_id: str, gemgem_df, gold_karat: int, making_charge_per_g=20, markup_pct=15):
    row = gemgem_df[gemgem_df['listing_id'] == listing_id]
    if row.empty:
        return 0.0
    price_details = row['details'].values[0]
    weights = extract_weights(price_details)
    metal_weight = weights["metal_weight"]
    diamond_weight = weights["diamond_weight"]
    diamond_source = weights["diamond_source"]

    gold_prices = get_gold_prices_per_gram_usd()
    gold_key = f"{gold_karat}K"
    gold_price_per_g = gold_prices.get(gold_key, gold_prices["24K"])
    gold_weight = metal_weight if metal_weight > 0 else diamond_weight * 1.5
    gold_cost = gold_weight * gold_price_per_g
    making_charge = gold_weight * making_charge_per_g
    diamond_price_per_carat = 400 if diamond_source.lower() == "lab" else 1500
    diamond_cost = diamond_weight * diamond_price_per_carat
    base_price = gold_cost + making_charge + diamond_cost
    return round(base_price * (1 + markup_pct / 100), 2)

# ==============================
# ELASTIC + NORMALIZER HELPERS
# ==============================
@st.cache_resource
def load_model():
    return SentenceTransformer(MODEL_NAME)

@st.cache_resource
def connect_es():
    return Elasticsearch(ES_HOST, basic_auth=(ES_USER, ES_PASS), verify_certs=False, ssl_show_warn=False)

model = load_model()
es = connect_es()

def safe_float(val):
    try:
        f = float(val)
        if math.isnan(f):
            return None
        return f
    except Exception:
        return None

def parse_fraction_or_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    s = str(value).strip()
    if s == "":
        return None
    m = re.search(r"([0-9]+(?:\.[0-9]+)?)", s)
    if m:
        return float(m.group(1))
    if "/" in s:
        try:
            num, den = s.split("/")
            return float(num) / float(den)
        except Exception:
            pass
    return safe_float(s)

def normalize_gold_karat(value: Any) -> Optional[int]:
    if value is None:
        return None
    m = re.search(r"(\d{1,2})\s*[Kk]", str(value))
    if m:
        return int(m.group(1))
    return None

def extract_metal_type_and_color(s: str):
    s_low = str(s).lower()
    metal_type = None
    metal_color = None
    if "gold" in s_low:
        metal_type = "Gold"
    elif "silver" in s_low:
        metal_type = "Silver"
    elif "platinum" in s_low:
        metal_type = "Platinum"
    if "white" in s_low:
        metal_color = "White"
    elif "yellow" in s_low:
        metal_color = "Yellow"
    elif "rose" in s_low:
        metal_color = "Rose"
    return metal_type, metal_color

def try_parse_details_json(raw):
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return raw
    text = str(raw).strip()
    for attempt in (json.loads, ast.literal_eval):
        try:
            parsed = attempt(text)
            if isinstance(parsed, dict):
                return parsed
        except Exception:
            pass
    return {}

def detect_stone_type_from_text(s: str) -> Optional[str]:
    s_low = str(s).lower()
    for stone in ["diamond", "ruby", "sapphire", "emerald", "opal"]:
        if stone in s_low:
            return stone.capitalize()
    return None

def detect_shape_from_text(s: str) -> Optional[str]:
    s_low = str(s).lower()
    for shp in ["round", "princess", "pear", "oval", "emerald", "cushion"]:
        if shp in s_low:
            return shp.capitalize()
    return None

def normalize_gemgem_details(details_raw: Any, name: str, price: Any, category: Optional[str] = None) -> Dict[str, Any]:
    parsed = try_parse_details_json(details_raw)
    stone_type = None
    stone_shape = None
    carat_val = None
    gold_karat = None
    metal_type, metal_color = None, None
    if "Stone(s)" in parsed and isinstance(parsed["Stone(s)"], dict):
        stn = parsed["Stone(s)"]
        if "Carat Weight" in stn:
            carat_val = parse_fraction_or_float(stn["Carat Weight"])
        if "Stone Type" in stn:
            stone_type = stn["Stone Type"]
        if "Diamond Shape" in stn:
            stone_shape = stn["Diamond Shape"]
    if "Metal(s)" in parsed and isinstance(parsed["Metal(s)"], dict):
        mt = parsed["Metal(s)"].get("Metal")
        gold_karat = normalize_gold_karat(mt)
        metal_type, metal_color = extract_metal_type_and_color(mt)
    if not stone_type:
        stone_type = detect_stone_type_from_text(name)
    if not stone_shape:
        stone_shape = detect_shape_from_text(name)
    price_val = safe_float(price)
    return {
        "name": name,
        "price": price_val,
        "stone_type": stone_type,
        "stone_shape": stone_shape,
        "stone_carat_weight": carat_val,
        "metal_type": metal_type,
        "metal_color": metal_color,
        "gold_karat": gold_karat,
        "category": category,
        "source": "GemGem"
    }

def build_text_from_normalized(n):
    return " | ".join([
        str(n.get("name", "")),
        f"{n.get('stone_type','')} {n.get('stone_shape','')} {n.get('stone_carat_weight','')} Carat",
        f"{n.get('metal_type','')} {n.get('metal_color','')} {n.get('gold_karat','')}K"
    ])

def search_similar(es, embedding, normalized, tolerance, k=10):
    stone_type = normalized.get("stone_type")
    carat = normalized.get("stone_carat_weight")
    gold_karat = normalized.get("gold_karat")
    category = normalized.get("category")
    filters = []
    
    if stone_type:
        filters.append({"term": {"stone_type": stone_type}})
    if gold_karat:
        filters.append({"term": {"gold_karat": gold_karat}})
    if carat:
        filters.append({
        "range": {
            "stone_carat_weight": {
                "gte": round(carat - tolerance, 3),
                "lte": round(carat + tolerance, 3)
            }
        }
        })
    if category:
        filters.append({"term": {"category.keyword": category}})
    knn_query = {
        "field": "embedding",
        "query_vector": embedding,
        "k": k,
        "num_candidates": 50,
        "filter": {"bool": {"must": filters}}
    }
    resp = es.search(index=INDEX_NAME, knn=knn_query, size=k, _source=["name","price","url","stone_type","stone_carat_weight","gold_karat","category","source"])
    return [h["_source"] for h in resp["hits"]["hits"]]

# ==============================
# STREAMLIT UI
# ==============================
st.title("GemGem ↔ Competitor Pricing — Full Integration")

uploaded = st.file_uploader("Upload GemGem CSV", type=["csv"])
if not uploaded:
    st.info("Upload poc_gemgem.csv (columns: name, price, listing_id, details, category).")
    st.stop()

df = pd.read_csv(uploaded)
st.write(f"Loaded {len(df)} rows")

sel_method = st.radio("Select by", ("Name", "ID"))
product_list = df["name"].astype(str).tolist() if sel_method == "Name" else df["listing_id"].astype(str).tolist()
selected = st.selectbox("Product", product_list)
row = df[df[sel_method.lower()].astype(str) == str(selected)].iloc[0]

name = row.get("name", "")
price = row.get("price", None)
details_raw = row.get("details", None)
category = row.get("category", None)

normalized = normalize_gemgem_details(details_raw, name, price, category)
st.subheader("Normalized Product")
st.json(normalized)

tolerance = st.slider("Carat tolerance (±)", 0.1, 2.0, 0.5, 0.1)
text = build_text_from_normalized(normalized)
st.write("Canonical text for embedding:")
st.write(text)

embedding = model.encode(text, normalize_embeddings=True).tolist()
try:
    results = search_similar(es, embedding, normalized, tolerance, k=10)
except Exception as e:
    st.error(f"Elasticsearch query failed: {e}")
    st.stop()

if not results:
    st.warning("No similar competitor products found.")
    st.stop()

results_df = pd.DataFrame(results)
st.subheader("Top Matches")
st.dataframe(results_df)

prices = results_df["price"].dropna().astype(float).tolist()
avg_price = sum(prices) / len(prices) if prices else None
st.metric("Average Competitor Price", f"${avg_price:,.2f}" if avg_price else "N/A")
st.metric("GemGem Price", f"${safe_float(price):,.2f}" if safe_float(price) else "N/A")

# --------------------------
# Retail Price Estimation
# --------------------------
st.subheader("Retail Price Estimation (Metal Composition)")

try:
    gold_prices = get_gold_prices_per_gram_usd()
    st.write("Current gold prices per gram (USD):", gold_prices)

    karat_choice = st.selectbox("Select gold karat", list(gold_prices.keys()), index=2)
    making_charge = st.number_input("Making charge per gram ($)", 0.0, 200.0, 20.0)
    markup_pct = st.number_input("Markup percentage (%)", 0.0, 100.0, 15.0)

    retail_price = calculate_retail_price(
        listing_id=row["listing_id"],
        gemgem_df=df,
        gold_karat=int(karat_choice.replace("K", "")),
        making_charge_per_g=making_charge,
        markup_pct=markup_pct
    )

    st.metric("Estimated Retail Price", f"${retail_price:,.2f}")

    labels = ["GemGem", "Competitor Avg", "Retail Estimate"]
    vals = [safe_float(price) or 0, avg_price or 0, retail_price]
    fig, ax = plt.subplots()
    ax.bar(labels, vals)
    ax.set_ylabel("Price ($)")
    st.pyplot(fig)

except Exception as e:
    st.error(f"Retail price calculation failed: {e}")

with st.expander("Raw details (debug)"):
    st.write(details_raw)
    st.write(try_parse_details_json(details_raw))
