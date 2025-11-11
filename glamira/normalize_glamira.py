import csv
import json
import re

INPUT_CSV = "glamira/poc_glamira_final.csv"
OUTPUT_CSV = "glamira/poc_glamira_normalized.csv"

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

LAB_GROWN_KEYWORDS = [
    "lab grown", "lab-created", "lab created", "synthetic", "man made", "man-made", "cultured"
]


def parse_metal_info(value):
    gold_karat, metal_color, metal_type = "", "", ""
    if not value:
        return gold_karat, metal_color, metal_type

    karat_match = re.search(r"\d{1,2}K", value, re.IGNORECASE)
    if karat_match:
        gold_karat = karat_match.group(0)

    metals = ["Gold", "Platinum", "Silver", "Palladium"]
    for m in metals:
        if m.lower() in value.lower():
            metal_type = m
            break

    cleaned = value
    if gold_karat:
        cleaned = cleaned.replace(gold_karat, "")
    if metal_type:
        cleaned = re.sub(metal_type, "", cleaned, flags=re.IGNORECASE)

    metal_color = cleaned.strip()
    return gold_karat, metal_color, metal_type


def extract_attributes(details_json):
    attrs = {field: "" for field in NORMALIZED_FIELDS}
    try:
        details = json.loads(details_json) if details_json else {}
    except json.JSONDecodeError:
        return attrs

    center_stone = {}
    other_sections = {}

    for section, items in details.items():
        if isinstance(items, dict):
            if "center stone" in section.lower():
                center_stone.update(items)
            else:
                other_sections.update(items)

    mapping = {
        "stone_type": ["Center Stone", "Stone", "Accent Stone"],
        "stone_shape": ["Shape[?]", "Center Stone Shape", "Stone Shape", "Shape"],
        "stone_clarity": ["Stone Clarity[?]", "Center Stone Clarity", "Clarity"],
        "stone_color": ["Color[?]", "Stone Color", "Center Stone Color", "Color"],
        "stone_carat_weight": [
            "Total Stone Carat[?]", "Center Stone Carat", "Stone Carat", "Carat", "Weight", "Total Stone Carat"
        ],
        "metal_type": ["Metal", "Metal Type"],
        "metal_color": ["Metal Color", "Metal Colour"],
        "gold_karat": ["Gold Karat", "Gold Karat Value"],
        "ring_size": ["Ring Size", "Size"]
    }

    for norm_field, possible_keys in mapping.items():
        for key in possible_keys:
            if key in center_stone:
                attrs[norm_field] = center_stone[key]
                break
        if not attrs[norm_field]:
            for key in possible_keys:
                if key in other_sections:
                    attrs[norm_field] = other_sections[key]
                    break

    if "Color / Metal[?]" in details.get("General", {}):
        gold_karat, metal_color, metal_type = parse_metal_info(details["General"]["Color / Metal[?]"])
        if gold_karat:
            attrs["gold_karat"] = gold_karat
        if metal_color:
            attrs["metal_color"] = metal_color
        if metal_type:
            attrs["metal_type"] = metal_type

    return attrs


def clean_price(price_str):
    if not price_str:
        return ""
    cleaned = re.sub(r"[^\d.]", "", price_str)
    try:
        return float(cleaned)
    except ValueError:
        return ""


def infer_category(row):
    name = (row.get("name") or "").lower()
    url = (row.get("url") or "").lower()
    text = f"{name} {url}"

    if any(word in text for word in ["earring", "stud", "hoop", "drop"]):
        return "Earring"
    elif any(word in text for word in ["bracelet", "bangle", "cuff"]):
        return "Bracelet"
    elif any(word in text for word in ["necklace", "pendant", "chain"]):
        return "Necklace"
    elif any(word in text for word in ["ring", "engagement", "band"]):
        return "Ring"
    else:
        return "Unknown"


def is_lab_grown(stone_type):
    if not stone_type:
        return False
    text = stone_type.lower()
    return any(keyword in text for keyword in LAB_GROWN_KEYWORDS)


if __name__ == "__main__":
    with open(INPUT_CSV, newline="", encoding="utf-8") as infile, \
         open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as outfile:

        reader = csv.DictReader(infile)
        fieldnames = ["name", "price", "url"] + NORMALIZED_FIELDS + ["category", "source"]
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        writer.writeheader()

        for row in reader:
            extracted = extract_attributes(row.get("details", ""))
            if is_lab_grown(extracted.get("stone_type", "")):
                continue

            out_row = {
                "name": row.get("name", ""),
                "price": clean_price(row.get("price", "")),
                "url": row.get("url", ""),
                **extracted,
                "category": infer_category(row),
                "source": "Glamira"
            }
            writer.writerow(out_row)

    print(f"✅ Normalized CSV saved as {OUTPUT_CSV}")
