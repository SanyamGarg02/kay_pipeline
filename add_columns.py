import os
import pandas as pd

# Input and output folder paths
input_folder = "updated_datasets_v2"
output_folder = "updated_datasets_v2_with_columns"
os.makedirs(output_folder, exist_ok=True)

# Desired column order
NEW_COLUMNS = [
    "id",
    "name",
    "price",
    "url",
    "url_hash",
    "stone_type",
    "stone_shape",
    "stone_clarity",
    "stone_color",
    "stone_carat_weight",
    "metal_type",
    "metal_color",
    "gold_karat",
    "ring_size",
    "category",
    "source",
    "status"
]

for filename in os.listdir(input_folder):
    if filename.endswith(".csv"):
        print(f"Processing {filename} ...")

        file_path = os.path.join(input_folder, filename)
        df = pd.read_csv(file_path)

        # Auto-generate id
        df["id"] = range(1, len(df) + 1)

        # Add empty columns if missing
        if "url_hash" not in df.columns:
            df["url_hash"] = ""
        if "status" not in df.columns:
            df["status"] = ""

        # Reorder columns
        df = df.reindex(columns=NEW_COLUMNS)

        # Save updated file
        output_path = os.path.join(output_folder, filename)
        df.to_csv(output_path, index=False)

        print(f"Saved updated file to: {output_path}")

print("All files updated successfully!")
