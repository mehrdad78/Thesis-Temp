import csv

# Replace 'your_file.csv' with the path to your CSV file
file_path = '2000000to2999999_BlockTransaction_part6.csv'

with open(file_path, mode='r', newline='', encoding='utf-8') as file:
    reader = csv.reader(file)
    row_count = sum(1 for row in reader)

print(f'Total number of rows: {row_count}')
