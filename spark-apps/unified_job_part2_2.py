import csv
import os
import sys
import time
from datetime import datetime

from pyspark.sql import SparkSession

from etl_pipeline import etl_pipeline
from ml_pipeline import ml_pipeline

# Usage: unified_job.py <random_forest|linear_regression>
MODEL = sys.argv[1]
RESULTS_FILE = f"/opt/spark-apps/results_unified_{MODEL}.csv"


'''
Part 2, task 2

Simultaneous Distributed Machine Learning on the Unified Dataset:
One job per model (random forest, linear regression), both trained on the
unified dataset and started at the same time so they share the cluster.
'''


def save_result(model_name, started, etl_seconds, ml_seconds,
                rows, model_info):

    row = {
        "started": started,
        "model": model_name,
        "rows": rows,
        "etl_seconds": round(etl_seconds, 2),
        "ml_seconds": round(ml_seconds, 2),
        "total_seconds": round(etl_seconds + ml_seconds, 2),
        **model_info
    }

    write_header = not os.path.exists(RESULTS_FILE)

    with open(RESULTS_FILE, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=row.keys())

        if write_header:
            writer.writeheader()

        writer.writerow(row)


if __name__ == "__main__":

    spark = SparkSession.builder \
        .appName(f"crop_yield_unified_{MODEL}") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    started = datetime.now().isoformat(timespec="seconds")

    # ETL: Load and combine all three datasets
    print("Starting unified ETL pipeline...")

    start = time.perf_counter()
    df = etl_pipeline(spark)
    rows = df.count()
    etl_seconds = time.perf_counter() - start

    print(f"Unified dataset: {rows} rows")
    print(f"ETL completed in {etl_seconds:.2f} seconds")

    # Train only the model given on the command line
    for model_name in [MODEL]:

        print(f"Training {model_name}...")

        start = time.perf_counter()

        _, _, model_info = ml_pipeline(df, model_name)

        ml_seconds = time.perf_counter() - start

        save_result(
            model_name,
            started,
            etl_seconds,
            ml_seconds,
            rows,
            model_info
        )

        print(f"{model_name} completed in {ml_seconds:.2f} seconds")

    df.unpersist()
    spark.stop()

    print("Unified Spark job completed.")