import csv

file_path = "./2000000to2999999_BlockTransaction_part6.csv"

with open(file_path, "r", newline="", encoding="utf-8") as file:
    reader = csv.reader(file)
    next(reader, None)  # skip header
    row_count = sum(1 for row in reader)

print(f"Total data rows: {row_count}")