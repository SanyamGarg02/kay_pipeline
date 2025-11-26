import os
import pandas as pd

# Folder paths
folder1 = "updated_datasets_v1"
folder2 = "updated_datasets_v2"

# Output folder
output_folder = "updated_datasets_final"
os.makedirs(output_folder, exist_ok=True)

# File names to combine
file_names = [
    "poc_1stdibs_normalized.csv",
    "poc_glamira_normalized.csv",
    "poc_kay_normalized.csv",
    "poc_rarecarat_normalized.csv"
]

for file in file_names:
    file1_path = os.path.join(folder1, file)
    file2_path = os.path.join(folder2, file)

    print(f"Combining {file} ...")

    # Read the CSV files
    df1 = pd.read_csv(file1_path)
    df2 = pd.read_csv(file2_path)

    # Combine and remove duplicates
    df_final = pd.concat([df1, df2], ignore_index=True).drop_duplicates()

    # Save final result
    output_path = os.path.join(output_folder, file.replace(".csv", "_final.csv"))
    df_final.to_csv(output_path, index=False)

    print(f"Saved combined file to: {output_path}")

print("All files combined successfully!")
