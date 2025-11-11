# app.py
import os
import re
import ast
import json
import math
import time
from datetime import datetime
from typing import Any, Dict, Optional

import pandas as pd
import streamlit as st
import requests
import matplotlib.pyplot as plt

from dotenv import load_dotenv

load_dotenv()

# -------------------------
# CONFIG
# -------------------------
DEFAULT_PRICE_GRID = os.getenv("PRICE_GRID_PATH", "prices.csv")
CACHE_FILE = "cached_metal_prices.json"
METAL_API_KEY = os.getenv("METAL_API_KEY", "")

# -------------------------
# UTILITIES
# -------------------------
def safe_json_load(s):
    try:
        return json.loads(s)
    except Exception:
        try:
            return ast.literal_eval(s)
        except Exception:
            return None

def try_parse_details_json(raw):
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return raw
    text = str(raw).strip()
    if not text:
        return {}
    parsed = safe_json_load(text)
    if isinstance(parsed, dict):
        return parsed
    try:
        fixed = text.replace('""', '"')
        parsed = json.loads(fixed)
        if isinstance(parsed, dict):
            return parsed
    except Exception:
        pass
    return {}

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
    try:
        return float(s)
    except Exception:
        return None

def detect_clarity_from_text(s: str) -> Optional[str]:
    if not s:
        return None
    s_up = str(s).upper()
    clarities = ["FL","IF","VVS1","VVS2","VS1","VS2","SI1","SI2","I1","I2","I3"]
    for c in clarities:
        if re.search(r"\b" + re.escape(c) + r"\b", s_up):
            return c
    return None

def detect_color_from_text(s: str) -> Optional[str]:
    if not s:
        return None
    s_up = str(s).upper()
    m = re.search(r"(?:COLOR|COL|COLOR:|COL:)\s*([D-Z])\b", s_up)
    if m:
        return m.group(1)
    if "COLOR" in s_up or "GRADE" in s_up:
        m2 = re.search(r"\b([D-Z])\b", s_up)
        if m2:
            return m2.group(1)
    return None

def detect_shape_from_text(s: str) -> Optional[str]:
    s_low = str(s).lower()
    if "round" in s_low or "brilliant" in s_low or "br " in s_low or "brilliant round" in s_low:
        return "BR"
    for shp in ["princess", "pear", "oval", "emerald", "cushion"]:
        if shp in s_low:
            return shp.capitalize()
    return None

def detect_stone_type_from_text(s: str) -> Optional[str]:
    s_low = str(s).lower()
    for stone in ["diamond","ruby","sapphire","emerald","opal"]:
        if stone in s_low:
            return stone.capitalize()
    return None

# -------------------------
# METAL PRICE FETCHER
# -------------------------
def fetch_metal_rates_from_api():
    if not METAL_API_KEY:
        raise RuntimeError("No METAL_API_KEY configured")
    url = f"https://api.metalpriceapi.com/v1/latest?api_key={METAL_API_KEY}&base=USD&currencies=XPT,XAU,XAG"
    resp = requests.get(url, timeout=10)
    resp.raise_for_status()
    data = resp.json()
    return data.get("rates", {})

def get_metal_prices_per_gram_usd():
    """
    Robust fetcher + cache migrator.
    Accepts older cache shapes and upgrades to canonical:
    { "date": "...", "prices": { "Gold": {"24K":..,...}, "Platinum": .., "Silver": .. } }
    """
    # Try read cache and accept legacy shapes
    cached = None
    try:
        if os.path.exists(CACHE_FILE):
            with open(CACHE_FILE, "r") as f:
                cached = json.load(f)
    except Exception:
        cached = None

    # If cache looks canonical and still valid week, return it
    try:
        if isinstance(cached, dict) and cached.get("date") == datetime.today().strftime("%Y-%W"):
            prices = cached.get("prices")
            if isinstance(prices, dict) and "Gold" in prices and "Platinum" in prices and "Silver" in prices:
                return prices
    except Exception:
        pass

    # If cache is legacy shape like {"prices": {"24K":..., "22K":...}} upgrade it
    if isinstance(cached, dict) and isinstance(cached.get("prices"), dict):
        legacy = cached["prices"]
        # detect legacy where top-level keys are karats (contain digits and 'K' or digits only)
        if any(re.search(r"\d{1,2}", str(k)) for k in legacy.keys()):
            # build Gold dict from legacy mapping (normalize keys to "24K" style)
            gold_prices = {}
            for k, v in legacy.items():
                try:
                    # accept keys like "24K" or "24"
                    m = re.search(r"(\d{1,2})", str(k))
                    if m:
                        gold_prices[f"{int(m.group(1))}K"] = float(v)
                except Exception:
                    continue
            # set defaults for platinum/silver (will attempt live fetch below to replace)
            prices_candidate = {"Gold": gold_prices, "Platinum": None, "Silver": None}
        else:
            prices_candidate = None
    else:
        prices_candidate = None

    # Attempt live fetch from API
    platinum_per_g = None
    gold_prices_live = None
    silver_per_g = None
    try:
        url = f"https://api.metalpriceapi.com/v1/latest?api_key={METAL_API_KEY}&base=USD&currencies=XPT,XAU,XAG"
        resp = requests.get(url, timeout=10)
        resp.raise_for_status()
        rates = resp.json().get("rates", {})

        def usd_per_troy(symbol):
            usdkey = "USD" + symbol
            if usdkey in rates and rates[usdkey]:
                return float(rates[usdkey])
            if symbol in rates and rates[symbol]:
                val = float(rates[symbol])
                if val != 0:
                    return 1.0 / val
            return None

        usd_per_xau = usd_per_troy("XAU")
        usd_per_xpt = usd_per_troy("XPT")
        usd_per_xag = usd_per_troy("XAG")

        def per_g_from_troy(usd_per_troy):
            return None if usd_per_troy is None else (usd_per_troy / 31.1035)

        gold_per_g_24k = per_g_from_troy(usd_per_xau)
        platinum_per_g = per_g_from_troy(usd_per_xpt)
        silver_per_g = per_g_from_troy(usd_per_xag)

        karats = [24,22,18,14,10]
        if gold_per_g_24k:
            gold_prices_live = {f"{k}K": round(gold_per_g_24k * (k / 24), 2) for k in karats}
    except Exception:
        # we will fall back to cache-derived or defaults below
        gold_prices_live = None

    # compose final canonical prices dict with priority:
    # live > upgraded-legacy > cached canonical > hard defaults
    final_gold = None
    if gold_prices_live:
        final_gold = gold_prices_live
    elif prices_candidate and isinstance(prices_candidate.get("Gold"), dict) and prices_candidate["Gold"]:
        final_gold = prices_candidate["Gold"]
    elif isinstance(cached, dict) and isinstance(cached.get("prices"), dict) and isinstance(cached["prices"].get("Gold"), dict):
        final_gold = cached["prices"]["Gold"]
    else:
        final_gold = {"24K": 70.0, "22K": 64.2, "18K": 52.5, "14K": 40.8, "10K": 29.2}

    final_platinum = None
    if platinum_per_g is not None:
        final_platinum = round(float(platinum_per_g), 4)
    elif isinstance(cached, dict) and isinstance(cached.get("prices"), dict) and cached["prices"].get("Platinum") is not None:
        final_platinum = cached["prices"]["Platinum"]
    else:
        final_platinum = 30.0

    final_silver = None
    if silver_per_g is not None:
        final_silver = round(float(silver_per_g), 4)
    elif isinstance(cached, dict) and isinstance(cached.get("prices"), dict) and cached["prices"].get("Silver") is not None:
        final_silver = cached["prices"]["Silver"]
    else:
        final_silver = 0.6

    final_prices = {"Gold": final_gold, "Platinum": final_platinum, "Silver": final_silver}

    # write canonical cache (best-effort)
    try:
        with open(CACHE_FILE, "w") as f:
            json.dump({"date": datetime.today().strftime("%Y-%W"), "prices": final_prices}, f)
    except Exception:
        pass

    return final_prices


# -------------------------
# DIAMOND PRICE GRID
# -------------------------
class DiamondPriceGrid:
    def __init__(self, csv_path: Optional[Any] = None):
        self.rows = []
        if csv_path:
            self._load(csv_path)

    def _load(self, path_or_file):
        df = pd.read_csv(path_or_file)
        expected = {"shape","clarity","color","carat_start","carat_end","price_per_carat"}
        if not expected.issubset(set(c.strip() for c in df.columns)):
            raise ValueError(f"Diamond price CSV missing required columns: {', '.join(sorted(expected - set(df.columns)))}")
        for _, r in df.iterrows():
            try:
                shape = str(r["shape"]).strip().upper()
                clarity = str(r["clarity"]).strip().upper() if pd.notna(r["clarity"]) else ""
                color = str(r["color"]).strip().upper() if pd.notna(r["color"]) else ""
                start = float(r["carat_start"])
                end = float(r["carat_end"])
                price = float(r["price_per_carat"])
                if start > end:
                    start, end = end, start
                self.rows.append({"shape":shape,"clarity":clarity,"color":color,"start":start,"end":end,"price":price})
            except Exception:
                continue

    def get_price_per_carat(self, shape: Optional[str], clarity: Optional[str], color: Optional[str], carat: float) -> Optional[float]:
        shape = (shape or "BR").upper()
        clarity = (clarity or "I3").upper()
        color = (color or "H").upper()
        carat = float(carat or 0.0)

        candidates = [r for r in self.rows if r["shape"] == shape and r["clarity"] == clarity and r["color"] == color]
        for r in candidates:
            if r["start"] <= carat <= r["end"]:
                return r["price"]

        candidates = [r for r in self.rows if r["shape"] == shape and r["color"] == color]
        for r in candidates:
            if r["start"] <= carat <= r["end"]:
                return r["price"]

        candidates = [r for r in self.rows if r["color"] == color]
        if candidates:
            best = min(candidates, key=lambda r: abs(((r["start"] + r["end"]) / 2.0) - carat))
            return best["price"]
        return None

# -------------------------
# NORMALIZER
# -------------------------
def normalize_gemgem_details(details_raw: Any, name: str, price: Any, category: Optional[str]=None) -> Dict[str,Any]:
    parsed = try_parse_details_json(details_raw)
    stone_type = None
    stone_shape = None
    carat_val = None
    gold_karat = None
    metal_type = None
    metal_color = None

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
        if mt:
            m_low = str(mt).lower()
            if "gold" in m_low:
                metal_type = "Gold"
                m = re.search(r"(\d{1,2})\s*K", mt, flags=re.IGNORECASE)
                if m:
                    gold_karat = int(m.group(1))
            elif "platinum" in m_low:
                metal_type = "Platinum"
            elif "silver" in m_low:
                metal_type = "Silver"
            if "white" in m_low:
                metal_color = "White"
            if "yellow" in m_low:
                metal_color = "Yellow"
            if "rose" in m_low:
                metal_color = "Rose"

    if not stone_type:
        stone_type = detect_stone_type_from_text(name)
    if not stone_shape:
        stone_shape = detect_shape_from_text(name)
    price_val = None
    try:
        price_val = float(price) if price is not None and price != "" else None
    except Exception:
        price_val = None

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
        "source": parsed.get("source","natural") if isinstance(parsed, dict) else "natural",
        "raw_parsed": parsed
    }

# -------------------------
# RETAIL PRICE CALC
# -------------------------
def extract_weights(details_str):
    parsed = try_parse_details_json(details_str)
    metal_weight = 0.0
    total_ctw = 0.0
    diamond_qty = 0
    source_type = "natural"
    if isinstance(parsed, dict):
        specs = parsed.get("Specifications", {})
        if isinstance(specs, dict):
            iw = specs.get("Item Weight") or specs.get("ItemWeight")
            if iw:
                metal_weight = parse_fraction_or_float(iw) or 0.0
        stones = parsed.get("Stone(s)")
        if isinstance(stones, dict):
            ctw = stones.get("Carat Weight") or stones.get("CaratWeight")
            if ctw:
                total_ctw = parse_fraction_or_float(ctw) or 0.0
            qty = stones.get("Quantity") or stones.get("quantity")
            if qty:
                diamond_qty = int(parse_fraction_or_float(qty) or 0)
        if "source" in parsed:
            source_type = parsed.get("source", source_type)
    return {"metal_weight":metal_weight,"total_diamond_ctw":total_ctw,"diamond_quantity":diamond_qty,"diamond_source":source_type}

def calculate_retail_price(listing_id: str, gemgem_df: pd.DataFrame, price_grid: DiamondPriceGrid, gold_karat: int, making_charge_per_g=20, markup_pct=15):
    row = gemgem_df[gemgem_df['listing_id'] == listing_id]
    if row.empty:
        return 0.0, {}
    row = row.iloc[0]
    name = row.get("name","")
    details_raw = row.get("details", None)
    weights = extract_weights(details_raw)
    metal_weight = weights["metal_weight"]
    total_ctw = weights["total_diamond_ctw"]
    diamond_quantity = weights["diamond_quantity"] or 0
    diamond_source = weights["diamond_source"]

    if diamond_quantity == 0:
        diamond_quantity = 1

    per_stone_carat = (total_ctw / diamond_quantity) if diamond_quantity > 0 else total_ctw
    if (per_stone_carat == 0 or math.isclose(per_stone_carat, 0.0)) and total_ctw == 0:
        p = parse_fraction_or_float(name)
        per_stone_carat = p or 0.0

    parsed = try_parse_details_json(details_raw)
    clarity = None
    color = None
    metal_type = None
    if isinstance(parsed, dict):
        st = parsed.get("Stone(s)")
        if isinstance(st, dict):
            clarity = st.get("Clarity") or st.get("clarity")
            color = st.get("Color") or st.get("color")
        mt = parsed.get("Metal(s)")
        if isinstance(mt, dict):
            metal_raw = mt.get("Metal") or ""
            metal_type = metal_raw

    if not clarity:
        clarity = detect_clarity_from_text(name) or detect_clarity_from_text(str(details_raw))
    if not color:
        color = detect_color_from_text(name) or detect_color_from_text(str(details_raw))
    if not clarity:
        clarity = "I3"
    if not color:
        color = "H"

    price_per_ct = price_grid.get_price_per_carat(shape="BR", clarity=clarity, color=color, carat=per_stone_carat)
    if price_per_ct is None:
        price_per_ct = 400 if str(diamond_source).lower()=="lab" else 1500

    diamond_cost = price_per_ct * per_stone_carat * diamond_quantity

    metal_prices = get_metal_prices_per_gram_usd()
    gold_prices = metal_prices.get("Gold", {})
    platinum_price_per_g = metal_prices.get("Platinum")

    use_platinum = False
    if metal_type and isinstance(metal_type,str) and "platinum" in metal_type.lower():
        use_platinum = True

    if use_platinum and platinum_price_per_g is not None:
        metal_price_per_g = platinum_price_per_g
    else:
        gold_key = f"{gold_karat}K"
        metal_price_per_g = gold_prices.get(gold_key, list(gold_prices.values())[0] if gold_prices else 70.0)

    metal_weight_used = metal_weight if metal_weight > 0 else (total_ctw * 1.5)
    metal_cost = metal_weight_used * metal_price_per_g
    making_charge = metal_weight_used * making_charge_per_g

    base_price = metal_cost + making_charge + diamond_cost
    final_price = round(base_price * (1 + markup_pct / 100), 2)

    breakdown = {
        "total_ctw": total_ctw,
        "diamond_quantity": diamond_quantity,
        "per_stone_carat": per_stone_carat,
        "clarity_used": clarity,
        "color_used": color,
        "price_per_ct_used": price_per_ct,
        "diamond_cost": diamond_cost,
        "metal_type_detected": metal_type or "Gold",
        "metal_price_per_g": metal_price_per_g,
        "metal_weight_used_g": metal_weight_used,
        "metal_cost": metal_cost,
        "making_charge": making_charge,
        "base_price": base_price,
        "markup_pct": markup_pct,
        "final_price": final_price,
        "diamond_source": diamond_source
    }
    return final_price, breakdown

# -------------------------
# STREAMLIT UI
# -------------------------
st.title("GemGem ↔ Competitor Pricing — Final")

st.sidebar.header("Uploads / Settings")
price_file = st.sidebar.file_uploader("Diamond price CSV (shape,clarity,color,carat_start,carat_end,price_per_carat) - optional", type=["csv"])
if price_file:
    try:
        PRICE_GRID = DiamondPriceGrid(price_file)
        st.sidebar.success("Diamond price grid loaded from upload.")
    except Exception as e:
        st.sidebar.error(f"Failed to load uploaded diamond grid: {e}")
        PRICE_GRID = DiamondPriceGrid(None)
else:
    if os.path.exists(DEFAULT_PRICE_GRID):
        try:
            PRICE_GRID = DiamondPriceGrid(DEFAULT_PRICE_GRID)
            st.sidebar.info(f"Loaded diamond grid from default path: {DEFAULT_PRICE_GRID}")
        except Exception as e:
            st.sidebar.error(f"Failed to load default diamond grid: {e}")
            PRICE_GRID = DiamondPriceGrid(None)
    else:
        PRICE_GRID = DiamondPriceGrid(None)
        st.sidebar.warning("No diamond grid loaded. Upload via sidebar or place CSV at DEFAULT_PRICE_GRID.")

uploaded = st.file_uploader("Upload GemGem CSV (name,price,listing_id,details,category) - required", type=["csv"])
if not uploaded:
    st.info("Please upload your GemGem product CSV (columns: name,price,listing_id,details,category).")
    st.stop()

df = pd.read_csv(uploaded)
required = {"name","price","listing_id","details","category"}
if not required.issubset(set(c.strip() for c in df.columns.astype(str))):
    st.error("GemGem CSV missing required columns. Provide header with: name,price,listing_id,details,category")
    st.stop()

sample_details = df["details"].dropna().astype(str)
if sample_details.empty or all(try_parse_details_json(x) == {} for x in sample_details.head(5)):
    st.error("CSV 'details' seems empty or not JSON-like. Ensure 'details' contains JSON-like dicts in at least one row.")
    st.stop()

st.write(f"Loaded {len(df)} rows")

sel_method = st.radio("Select by", ("Name","ID"))
product_list = df["name"].astype(str).tolist() if sel_method=="Name" else df["listing_id"].astype(str).tolist()
selected = st.selectbox("Product", product_list)
row = df[df[sel_method.lower()].astype(str) == str(selected)].iloc[0]

name = row.get("name","")
price = row.get("price", None)
details_raw = row.get("details", None)
category = row.get("category", None)

normalized = normalize_gemgem_details(details_raw, name, price, category)
st.subheader("Normalized Product")
st.json(normalized)

metal_prices = get_metal_prices_per_gram_usd()
st.write("Metal reference prices (debug):", metal_prices)

gold_dict = None
if isinstance(metal_prices, dict):
    g = metal_prices.get("Gold")
    if isinstance(g, dict) and len(g)>0:
        gold_dict = g

if gold_dict:
    def karat_key(k):
        try:
            m = re.search(r"(\d+)", str(k))
            return -int(m.group(1)) if m else 0
        except Exception:
            return 0
    gold_keys = sorted([str(k) for k in gold_dict.keys()], key=karat_key)
else:
    gold_keys = ["24K","18K","14K"]

preferred = None
for pref in ("18K","24K"):
    if pref in gold_keys:
        preferred = gold_keys.index(pref); break
if preferred is None:
    preferred = min(1, len(gold_keys)-1)

karat_choice = st.selectbox("Select gold karat", gold_keys, index=preferred)

making_charge = st.number_input("Making charge per gram ($)", 0.0, 1000.0, 20.0)
markup_pct = st.number_input("Markup percentage (%)", 0.0, 500.0, 15.0)

final_price, breakdown = calculate_retail_price(
    listing_id=row["listing_id"],
    gemgem_df=df,
    price_grid=PRICE_GRID,
    gold_karat=int(karat_choice.replace("K","")),
    making_charge_per_g=making_charge,
    markup_pct=markup_pct
)

st.metric("Estimated Retail Price", f"${final_price:,.2f}")

# -------------------------
# Savings vs Retail (GemGem cheaper => positive savings)
# -------------------------
def safe_num(x):
    try:
        if x is None:
            return 0.0
        if isinstance(x, str):
            x = x.replace(",", "").replace("$", "").strip()
        return float(x)
    except Exception:
        return 0.0

gemgem_price_val = safe_num(price)
retail_est = safe_num(breakdown.get("final_price", final_price))

savings_signed = retail_est - gemgem_price_val  # positive => GemGem cheaper
savings_amount = max(0.0, savings_signed)
loss_amount = max(0.0, -savings_signed)

pct = (savings_signed / retail_est * 100) if retail_est > 0 else 0.0

labels = ["GemGem", "Retail Estimate", ("Savings" if savings_signed >= 0 else "Loss")]
vals = [gemgem_price_val, retail_est, savings_signed]

fig, ax = plt.subplots()
colors = ["tab:blue", "tab:orange", ("tab:green" if savings_signed >= 0 else "tab:red")]
bars = ax.bar(labels, vals, color=colors)
ax.set_ylabel("Price ($)")
ax.axhline(0, color="black", linewidth=0.6, linestyle="--")

for i, bar in enumerate(bars):
    h = bar.get_height()
    if i == 2:
        txt = f"${h:+,.2f}"
    else:
        txt = f"${h:,.2f}"
    if h >= 0:
        ax.annotate(txt, xy=(bar.get_x() + bar.get_width()/2, h),
                    xytext=(0, 6), textcoords="offset points",
                    ha="center", va="bottom", fontsize=9)
    else:
        ax.annotate(txt, xy=(bar.get_x() + bar.get_width()/2, h),
                    xytext=(0, -10), textcoords="offset points",
                    ha="center", va="top", fontsize=9)

st.pyplot(fig)

delta_pct_str = f"{pct:+.1f}%"
if savings_signed >= 0:
    st.metric("Savings (vs Retail)", f"${savings_amount:,.2f}", delta=delta_pct_str)
else:
    st.metric("Loss (GemGem > Retail)", f"${loss_amount:,.2f}", delta=delta_pct_str)

# -------------------------
# Breakdown
# -------------------------
st.subheader("Price Calculation Breakdown")
st.write(f"Diamond source: {breakdown.get('diamond_source')}")
st.markdown(f"""
- **Diamond total carat (ctw):** {breakdown.get('total_ctw')}
- **Quantity of stones:** {breakdown.get('diamond_quantity')}
- **Per-stone carat:** {breakdown.get('per_stone_carat'):.6f} ct
- **Clarity used:** {breakdown.get('clarity_used')}
- **Color used:** {breakdown.get('color_used')}
- **Price per ct (used):** ${breakdown.get('price_per_ct_used'):,.2f}
- **Diamond cost:** ${breakdown.get('diamond_cost'):,.2f}
- **Metal type detected:** {breakdown.get('metal_type_detected')}
- **Metal price per g:** ${breakdown.get('metal_price_per_g'):,.2f}
- **Metal weight used (g):** {breakdown.get('metal_weight_used_g')}
- **Metal cost:** ${breakdown.get('metal_cost'):,.2f}
- **Making charge:** ${breakdown.get('making_charge'):,.2f}
- **Base price (metal + making + diamond):** ${breakdown.get('base_price'):,.2f}
- **Markup (%):** {breakdown.get('markup_pct')}%
- **Final estimated retail price:** ${breakdown.get('final_price'):,.2f}
""")

with st.expander("Raw details (debug)"):
    st.write("details_raw:", details_raw)
    st.write("parsed details:", try_parse_details_json(details_raw))
    st.write("diamond grid rows (count):", len(PRICE_GRID.rows) if hasattr(PRICE_GRID,'rows') else 0)
