import pandas as pd

def extract_first_100_rows(input_file, output_file):
    try:
        # Read the CSV file
        df = pd.read_csv(input_file)

        # Extract the first 100 rows
        df_subset = df.head(100000)

        # Save to a new CSV file
        df_subset.to_csv(output_file, index=False)
        print(f"Successfully saved first 100 rows to '{output_file}'.")

    except Exception as e:
        print(f"An error occurred: {e}")

# Example usage
input_csv = 'selectedTxs_300K.csv'       # Replace with your input file path
output_csv = 'output_100000.csv' # Replace with your desired output file path
extract_first_100_rows(input_csv, output_csv)
