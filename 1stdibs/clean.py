import csv
import re

INPUT_CSV = "1stdibs/poc_1stdibs_normalized.csv"
OUTPUT_CSV = "1stdibs/1stdibs_normalized.csv"

PRICE_RE = re.compile(r"[^\d.]")
LAB_GROWN_RE = re.compile(r"\b(lab[\s-]*grown|lab[\s-]*created|man[\s-]*made|synthetic)\b", re.I)

def clean_price(price_str):
    if not price_str:
        return ""
    cleaned = PRICE_RE.sub("", price_str)
    try:
        return float(cleaned)
    except ValueError:
        return ""

with open(INPUT_CSV, newline="", encoding="utf-8") as infile, \
     open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as outfile:

    reader = csv.DictReader(infile)
    writer = csv.DictWriter(outfile, fieldnames=reader.fieldnames)
    writer.writeheader()

    for row in reader:
        stone_type = (row.get("stone_type") or "").lower()
        if LAB_GROWN_RE.search(stone_type):
            continue  # skip lab-grown/synthetic/man-made diamonds

        row["price"] = clean_price(row.get("price", ""))
        writer.writerow(row)

print(f"✅ Cleaned CSV saved as {OUTPUT_CSV}")
