# import csv
# import json

# INPUT_CSV = "poc_kay_final.csv"
# OUTPUT_CSV = "poc_kay_normalized.csv"

# # Define normalized columns
# NORMALIZED_FIELDS = [
#     "stone_type",
#     "stone_shape",
#     "stone_clarity",
#     "stone_color",
#     "stone_carat_weight",
#     "metal_type",
#     "metal_color",
#     "gold_karat",
#     "ring_size"
# ]

# def extract_attributes(details_json):
#     """
#     Parse the 'details' JSON and extract normalized attributes.
#     Leave blank ("") if not found.
#     """
#     attrs = {field: "" for field in NORMALIZED_FIELDS}
#     try:
#         details = json.loads(details_json) if details_json else {}
#     except json.JSONDecodeError:
#         return attrs

#     # Flatten all sections into key:value pairs
#     flat = {}
#     for section, items in details.items():
#         flat.update(items)

#     # Mapping
#     mapping = {
#         "stone_type": ["Stone Type"],
#         "stone_shape": ["Stone Shape"],
#         "stone_clarity": ["Clarity", "Stone 2 Diamond Clarity", "Stone 3 Diamond Clarity"],
#         "stone_color": ["Color", "Stone Color", "Stone 2 Diamond Color", "Stone 3 Diamond Color"],
#         "stone_carat_weight": ["Total Weight (CT. T.W.)", "Center Stone T.W."],
#         "metal_type": ["Metal Type"],
#         "metal_color": ["Metal Color"],
#         "gold_karat": ["Gold Karat"],
#         "ring_size": ["Standard Ring Size"]
#     }

#     for norm_field, possible_keys in mapping.items():
#         for key in possible_keys:
#             if key in flat:
#                 attrs[norm_field] = flat[key]
#                 break

#     return attrs

# if __name__ == "__main__":
#     with open(INPUT_CSV, newline="", encoding="utf-8") as infile, \
#          open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as outfile:

#         reader = csv.DictReader(infile)
#         fieldnames = ["name", "price", "url"] + NORMALIZED_FIELDS + ["source"]
#         writer = csv.DictWriter(outfile, fieldnames=fieldnames)
#         writer.writeheader()

#         for row in reader:
#             extracted = extract_attributes(row.get("details", ""))
#             out_row = {
#                 "name": row.get("name", ""),
#                 "price": row.get("price", ""),
#                 "url": row.get("url", ""),
#                 **extracted,
#                 "source": "Kay Jewellers"
#             }
#             writer.writerow(out_row)

#     print(f"✅ Normalized CSV saved as {OUTPUT_CSV}")
import csv
import json
import re

INPUT_CSV = "kay_jewelers/poc_kay_final.csv"
OUTPUT_CSV = "kay_jewelers/poc_kay_normalized.csv"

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


def clean_price(price_str):
    if not price_str:
        return ""
    cleaned = re.sub(r"[^\d.]", "", price_str)
    try:
        return float(cleaned)
    except ValueError:
        return ""


def clean_carat_weight(value):
    """Convert '3-5' → 4.0 (average), '3/5' → 0.6 (division), otherwise float."""
    if not value:
        return ""

    value = value.lower().replace("ct", "").strip()

    # Handle ranges like '3-5' or '0.75 - 1.25'
    if "-" in value:
        parts = [p.strip() for p in value.split("-") if p.strip()]
        try:
            nums = [float(p) for p in parts]
            if len(nums) == 2:
                return round(sum(nums) / 2, 3)
            elif len(nums) == 1:
                return nums[0]
        except ValueError:
            pass

    # Handle fractions like '3/5'
    if "/" in value:
        try:
            num, denom = value.split("/")
            return round(float(num) / float(denom), 3)
        except Exception:
            pass

    # Plain float
    try:
        return float(value)
    except ValueError:
        return ""


def extract_attributes(details_json):
    attrs = {field: "" for field in NORMALIZED_FIELDS}
    try:
        details = json.loads(details_json) if details_json else {}
    except json.JSONDecodeError:
        return attrs

    flat = {}
    for section, items in details.items():
        if isinstance(items, dict):
            flat.update(items)

    mapping = {
        "stone_type": ["Stone Type"],
        "stone_shape": ["Stone Shape"],
        "stone_clarity": ["Clarity", "Stone 2 Diamond Clarity", "Stone 3 Diamond Clarity"],
        "stone_color": ["Color", "Stone Color", "Stone 2 Diamond Color", "Stone 3 Diamond Color"],
        "stone_carat_weight": ["Total Weight (CT. T.W.)", "Center Stone T.W."],
        "metal_type": ["Metal Type"],
        "metal_color": ["Metal Color"],
        "gold_karat": ["Gold Karat"],
        "ring_size": ["Standard Ring Size"]
    }

    for norm_field, possible_keys in mapping.items():
        for key in possible_keys:
            if key in flat:
                attrs[norm_field] = flat[key]
                break

    # Normalize carat weight
    attrs["stone_carat_weight"] = clean_carat_weight(attrs.get("stone_carat_weight", ""))

    return attrs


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
                "source": "Kay Jewellers"
            }
            writer.writerow(out_row)

    print(f"✅ Normalized CSV saved as {OUTPUT_CSV}")
