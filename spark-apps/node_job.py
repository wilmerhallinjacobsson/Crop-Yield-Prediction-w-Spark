import csv
import os
import sys
import time
from datetime import datetime

from pyspark.sql import SparkSession

from etl_pipeline import extract_yield_data, preprocessing, repartition
from ml_pipeline import ml_pipeline


'''
Part 2: task 1

Simultaneous Machine Learning Jobs on Each Node’s Data:
- You will train separate machine learning models on the data located in
Worker 1, Worker 2, and the Master. These jobs will be executed at the
same time to simulate parallel machine learning tasks running
concurrently on the Spark cluster.
- Each node will handle its own portion of the dataset independently, but
all jobs will be triggered simultaneously, requiring you to configure the
Spark cluster to handle multiple jobs efficiently.
- Key configuration aspects include allocating memory and CPU resources
for each job to avoid contention and ensuring that both jobs can run
concurrently without bottlenecks

'''

# (Marteinn) I have made some changes here so that it will run experiements with both models.

# Associate each node with its corresponding data file. This allows the same code to be run on different nodes with different input data.
DATA_FILES = {
    "master": "/opt/spark-data/master/data_0.csv",
    "worker1": "/opt/spark-data/worker1/data_1.csv",
    "worker2": "/opt/spark-data/worker2/data_2.csv",
}

if __name__ == "__main__":
    node = sys.argv[1] # the first argument is the node name, e.g. "master", "worker1", or "worker2"

    spark = SparkSession.builder.appName(f"crop_yield_{node}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    started = datetime.now().isoformat(timespec="seconds")
    start = time.perf_counter() # Start the timer for ETL and ML processing

    raw_df = extract_yield_data(spark, DATA_FILES[node]) # Extract the raw data for the specified node
    df = repartition(spark, preprocessing(spark, raw_df)).cache() # Preprocess and repartition the data, then cache it for performance.
    rows = df.count() # Count the number of rows in the processed DataFrame. This is done after caching to avoid re-computation during ML processing.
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