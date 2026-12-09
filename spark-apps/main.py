from pyspark.sql import SparkSession
import time
from datetime import datetime
import csv
import os
import json
from urllib.request import urlopen

# TO RUN PIPELINE: bash submit_job.sh main.py

# inspired from https://www.dataquest.io/blog/build-your-first-etl-pipeline-with-pyspark/

# Import our ETL functions
from etl_pipeline import etl_pipeline as etl_pipe
from ml_pipeline import ml_pipeline as ml_pipe

RESULTS_FILE = "/opt/spark-apps/timings.csv" # All results stored in a single CSV file for analysis.


# Get resource information from Spark, including number of alive workers, 
# cores and memory per worker, executor and driver memory, and Docker resource limits for each worker.
def get_resources(spark):
    conf = spark.sparkContext.getConf()
    with urlopen("http://spark-master:8080/json/", timeout=10) as response:
        workers = {w["host"]: w for w in json.load(response)["workers"]
                   if w["state"] == "ALIVE"}

    resources = {
        "alive_workers": len(workers),
        "spark_cores_per_worker": ";".join(str(w["cores"]) for w in workers.values()),
        "spark_mb_per_worker": ";".join(str(w["memory"]) for w in workers.values()),
        "executor_memory": conf.get("spark.executor.memory", "default"),
        "driver_memory": conf.get("spark.driver.memory", "default"),
    }

    for name in ["worker1", "worker2"]:
        nano_cpus, mem_bytes = conf.get(f"spark.experiment.{name}").split("/")
        resources[f"{name}_docker_cpus"] = int(nano_cpus) / 1e9
        resources[f"{name}_docker_gb"] = round(int(mem_bytes) / 1024**3, 2)

    return resources

# Save timing information to a CSV file
def save_timing(spark, etl_time, ml_time, model_info):
    row = {
        "timestamp": datetime.now().isoformat(timespec="seconds"),  # container time, often UTC
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "adaptive_enabled": spark.conf.get("spark.sql.adaptive.enabled"),
        "locality_wait": spark.sparkContext.getConf().get("spark.locality.wait", "3s (default)"),
        "etl_seconds": round(etl_time, 2),
        "ml_seconds": round(ml_time, 2),
        "total_seconds": round(etl_time + ml_time, 2),
    }
    row.update(model_info)
    row.update(get_resources(spark))
    write_header = not os.path.exists(RESULTS_FILE)

    with open(RESULTS_FILE, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=row.keys())
        if write_header:
            writer.writeheader()
        writer.writerow(row)

# Main execution
# Runs the ETL and ML pipelines, measures their execution time, and saves the results to a CSV file.
if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("crop_yield_prediction") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    start = time.perf_counter()
    df = etl_pipe(spark)
    etl_time = time.perf_counter() - start

    # Changed this part so that it will run both model pipelines and save their timings to the same CSV file.
    start = time.perf_counter()
    _, _, model_info_rf = ml_pipe(df, "random_forest")
    ml_time_rf = time.perf_counter() - start
    save_timing(spark, etl_time, ml_time_rf, model_info_rf)

    start = time.perf_counter()
    _, _, model_info_lr = ml_pipe(df, "linear_regression")
    ml_time_lr = time.perf_counter() - start
    save_timing(spark, etl_time, ml_time_lr, model_info_lr)

    df.unpersist()
    spark.stop()
    print("Spark session closed")

   