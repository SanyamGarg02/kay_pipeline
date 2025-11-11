import csv
import json
import re
import os

INPUT_CSV = "1stdibs/product_details.csv"
OUTPUT_CSV = "1stdibs/poc_1stdibs_normalized.csv"

NORMALIZED_FIELDS = [
    "stone_type",
    "stone_shape",
    "stone_clarity",
    "stone_color",
    "stone_carat_weight",
    "metal_type",
    "metal_color",
    "gold_karat",
    "ring_size"
]

# Regex for cleaning
PRICE_RE = re.compile(r"[\$,€£,]")
CARAT_RE = re.compile(r"(\d+(?:\.\d+)?)\s*(?:ct|carat)", re.I)
GOLD_KARAT_RE = re.compile(r"(\d+)\s?[kK]\b")
CLARITY_RE = re.compile(r"\b(IF|VVS1|VVS2|VS1|VS2|SI1|SI2|I1|I2|I3)\b", re.I)
COLOR_GRADE_RE = re.compile(r"\b([D-M])\b", re.I)

def clean_price(price_str):
    if not price_str:
        return ""
    price_str = PRICE_RE.sub("", price_str)
    price_str = re.sub(r"[^\d.]", "", price_str)
    try:
        return float(price_str)
    except ValueError:
        return ""

def extract_attributes(details_json):
    attrs = {f: "" for f in NORMALIZED_FIELDS}
    try:
        details = json.loads(details_json) if details_json else {}
    except json.JSONDecodeError:
        return attrs

    text = " ".join(f"{k}: {v}" for k, v in details.items())
    text_lower = text.lower()

    # Skip lab-grown diamonds
    if "lab grown" in text_lower or "lab-created" in text_lower:
        return None

    # Infer metal info
    for key, val in details.items():
        if "metal" in key.lower():
            attrs["metal_type"] = val
            if "white" in val.lower():
                attrs["metal_color"] = "White"
            elif "yellow" in val.lower():
                attrs["metal_color"] = "Yellow"
            elif "rose" in val.lower():
                attrs["metal_color"] = "Rose"
        m = GOLD_KARAT_RE.search(val)
        if m:
            attrs["gold_karat"] = f"{m.group(1)}k"

    # Stone inference
    for key, val in details.items():
        if "stone" in key.lower() and not attrs["stone_type"]:
            attrs["stone_type"] = val
        if "shape" in key.lower():
            attrs["stone_shape"] = val
        if not attrs["stone_clarity"]:
            m = CLARITY_RE.search(val)
            if m:
                attrs["stone_clarity"] = m.group(1).upper()
        if not attrs["stone_color"]:
            m = COLOR_GRADE_RE.search(val)
            if m:
                attrs["stone_color"] = m.group(1).upper()
        if not attrs["stone_carat_weight"]:
            m = CARAT_RE.search(val)
            if m:
                attrs["stone_carat_weight"] = m.group(1)
        if "size" in key.lower() and not attrs["ring_size"]:
            attrs["ring_size"] = val

    return attrs

def infer_category(row):
    name = (row.get("name") or "").lower()
    url = (row.get("url") or "").lower()
    text = f"{name} {url}"
    if any(w in text for w in ["earring", "stud", "hoop", "drop"]):
        return "Earring"
    if any(w in text for w in ["bracelet", "bangle", "cuff"]):
        return "Bracelet"
    if any(w in text for w in ["necklace", "pendant", "chain"]):
        return "Necklace"
    if any(w in text for w in ["ring", "band", "engagement"]):
        return "Ring"
    return "Unknown"

if __name__ == "__main__":
    os.makedirs(os.path.dirname(OUTPUT_CSV) or ".", exist_ok=True)
    with open(INPUT_CSV, newline="", encoding="utf-8") as infile, \
         open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as outfile:

        reader = csv.DictReader(infile)
        fieldnames = ["name", "price", "url"] + NORMALIZED_FIELDS + ["category", "source"]
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()

        for row in reader:
            attrs = extract_attributes(row.get("details", ""))
            if attrs is None:  # Skip lab-grown
                continue

            out_row = {
                "name": row.get("name", ""),
                "price": clean_price(row.get("price", "")),
                "url": row.get("url", ""),
                **attrs,
                "category": infer_category(row),
                "source": "1stdibs"
            }
            writer.writerow(out_row)

    print(f"✅ Normalized CSV saved as {OUTPUT_CSV}")
