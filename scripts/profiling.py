import os
import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# CREATE SPARK SESSION AT THE START OF PROGRAM

spark =  SparkSession.builder\
        .appName("Referral Fraud Profiling")\
        .getOrCreate()

def profile_dataframe(df, df_name):
    
    rows = []

    for col in df.columns:
        null_count = df.filter(F.col(col).isNull()).count()
        distinct_count = df.select(col).distinct().count()
        dtype = str(dict(df.dtypes)[col])
        sample_value = df.select(col).limit(1).collect()
        sample_value = sample_value[0][0] if sample_value else None

        rows.append((df_name, col, dtype, null_count, distinct_count, sample_value))

    return rows


def run_profiling(input_path, output_path):
    """
    Loads all CSV files in input_path and generates profiling_report.csv
    """

    all_rows = []

    for filename in os.listdir(input_path):
        if filename.endswith(".csv"):
            df_name = filename.replace(".csv", "")
            file_path = os.path.join(input_path, filename)

            print(f"Profiling {df_name} ...")

            df = spark.read.csv(file_path, header=True, inferSchema=True)

            rows = profile_dataframe(df, df_name)
            all_rows.extend(rows)

    # Final schema
    schema = ["table_name", "column_name", "data_type", "null_count", "distinct_count", "sample_value"]

    spark.createDataFrame(all_rows, schema=schema) \
        .coalesce(1) \
        .write.csv(output_path, header=True, mode="overwrite")

    print(f"✔ Profiling report saved to: {output_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Data Profiling Script")

    parser.add_argument(
        "--input",
        default="data/",
        help="Path to input data folder containing CSVs"
    )

    parser.add_argument(
        "--output",
        default="output/profiling_report.csv",
        help="Output path for profiling report CSV"
    )

    args = parser.parse_args()

    run_profiling(args.input, args.output)

    spark.stop()
