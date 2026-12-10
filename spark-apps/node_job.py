import csv
import os
import sys
import time
from datetime import datetime

from pyspark.sql import SparkSession

from etl_pipeline import extract_yield_data, preprocessing, repartition
from ml_pipeline import ml_pipeline

# (Marteinn) I have made some changes here so that it will run experiements with both models.


DATA_FILES = {
    "master": "/opt/spark-data/master/data_0.csv",
    "worker1": "/opt/spark-data/worker1/data_1.csv",
    "worker2": "/opt/spark-data/worker2/data_2.csv",
}

if __name__ == "__main__":
    node = sys.argv[1]

    spark = SparkSession.builder.appName(f"crop_yield_{node}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    started = datetime.now().isoformat(timespec="seconds")
    start = time.perf_counter()

    raw_df = extract_yield_data(spark, DATA_FILES[node])
    df = repartition(spark, preprocessing(spark, raw_df)).cache()
    rows = df.count()
    etl_seconds = round(time.perf_counter() - start, 2)

    # One file per job, so concurrent jobs don't write to the same file
    path = f"/opt/spark-apps/results_{node}.csv"

    for model_name in ["random_forest", "linear_regression"]:
        t0 = time.perf_counter()
        _, _, model_info = ml_pipeline(df, model_name)
        row = {"node": node, "started": started, "rows": rows,
               "etl_seconds": etl_seconds,
               "ml_seconds": round(time.perf_counter() - t0, 2), **model_info}

        write_header = not os.path.exists(path)
        with open(path, "a", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=row.keys())
            if write_header:
                writer.writeheader()
            writer.writerow(row)

    spark.stop()