# Crop Yield Prediction with Apache Spark

A collaborative university project for **Big Data Analytics on Cloud Computing Infrastructures**, leveraging containerized Apache Spark via Docker for distributed data processing, Spark SQL ETL pipelines, MLlib machine learning, resource tuning, and concurrent workload analysis.

The Crop Yield dataset is sourced from [Kaggle](https://www.kaggle.com/datasets/patelris/crop-yield-prediction-dataset/data).

---

## Project Architecture & Assignment Mapping

This repository implements both mandatory parts of the distributed Spark project:

1. **Part 1 — Distributed Data Processing & Machine Learning Pipeline:**
   * **Cluster Setup:** 1 Spark Master node and 2 Spark Worker nodes orchestrated via Docker Compose with configurable CPU cores and memory limits.
   * **Manual Data Splitting & Unified Loading:** The dataset is partitioned across `spark-data/master/`, `spark-data/worker1/`, and `spark-data/worker2/` (`data_setup.py`), then loaded and unified across nodes during distributed execution.
   * **Spark SQL ETL (`etl_pipeline.py`):** Performs distributed repartitioning, cleaning, filtering, and aggregation grouped by `area`, `item`, and `year`.
   * **Spark MLlib Pipeline & Hyperparameter Tuning (`ml_pipeline.py`):** Applies chronological `year`-based train/test and cross-validation splits, string indexing/encoding, feature vector assembly, and a `RandomForestRegressor` tuned via `ParamGrid` (`numTrees`, `maxDepth`).
   * **Resource Management & Monitoring:** Supports tuning executor memory, driver memory, worker cores, shuffle partitions (`spark.sql.shuffle.partitions`), Adaptive Query Execution (AQE), and scheduling latency (`spark.locality.wait=0s`), monitored via the Spark Web UI and logged to `timings.csv`.

2. **Part 2 — Comparing Distributed ML vs. Simultaneous Per-Node ML:**
   * **Simultaneous Per-Node Jobs (`run_parallel.sh` & `node_job.py`):** Executes three independent Spark ML training jobs concurrently on the Master, Worker 1, and Worker 2 nodes, each training exclusively on its local data partition and outputting metrics/timings to `results_master.csv`, `results_worker1.csv`, and `results_worker2.csv`.
   * **Unified Distributed Job (`submit_job.sh` & `main.py`):** Trains the distributed ML model across the unified dataset spread over all cluster nodes, enabling direct comparison of model performance, training time, and resource utilization against the simultaneous per-node runs.

---

## Prerequisites

1. **Docker Desktop** (Make sure it is open and running before executing scripts).
2. **(For Windows)** Git Bash / Ubuntu (WSL).
3. **(macOS/Linux)** Native Unix terminal.

---

## Getting Started

### 1. Environment & Resource Configuration

Copy `env.txt` to `.env` to configure worker CPU cores, worker memory, and container memory limits before starting the cluster:

```bash
cp env.txt .env
```

Key variables in `.env`:
* `SPARK_WORKER_CORES` — CPU cores allocated to each Spark worker.
* `SPARK_WORKER_MEMORY` — Memory allocated to each Spark worker executor pool.
* `SPARK_CONTAINER_MEMORY` — Total Docker container memory limit per worker.

### 2. Dataset Setup (Manual Splitting Across Nodes)

Raw data is not tracked in Git. Follow these steps to download and manually split the dataset across the Master, Worker 1, and Worker 2 directories:

#### A. Kaggle Credentials (One-time setup)
1. Go to [kaggle.com/settings](https://www.kaggle.com/settings).
2. Under the **API** section, click **Create New Token** (or copy your Access Token).
3. On Linux/WSL/macOS, place the token in:
```bash
mkdir -p ~/.kaggle
echo "YOUR_KGAT_TOKEN" > ~/.kaggle/access_token
chmod 600 ~/.kaggle/access_token
```

#### B. Create a Virtual Environment & Install Packages
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r data-setup-requirements.txt
```

#### C. Run the Data Setup Script
Downloads the dataset and splits it into three partitions (`spark-data/master/`, `spark-data/worker1/`, and `spark-data/worker2/`):
```bash
python data_setup.py
```

---

## Spark Cluster Setup & Monitoring

### 1. Start the Spark Cluster
Build the Python-enabled Spark image and launch the Master and 2 Worker containers in the background:
```bash
bash spark_cluster_init.sh
```

### 2. Monitor via Spark Web UI
Track active workers, task distribution, executor memory usage, and CPU utilization in real time:
* **Spark Master Web UI:** [http://localhost:8080](http://localhost:8080)

---

## Part 1: Running the Distributed ETL & ML Pipeline

### Pipeline Overview (`spark-apps/`)
* **`main.py`**: Entry point that executes both the ETL and ML pipelines on the unified dataset, measures stage execution durations, and records Spark cluster configuration metadata.
* **`etl_pipeline.py`**: Reads the partitioned data across nodes, applies Spark SQL transformations, cleans records, and aggregates features by `area`, `item`, and `year`.
* **`ml_pipeline.py`**:
  * Splits data chronologically by `year` into training and test sets, and performs temporal cross-validation (ensuring validation sets always evaluate on later years than training sets).
  * Builds a Spark MLlib `Pipeline` converting categorical string columns to numeric indices and assembling feature vectors.
  * Trains a `RandomForestRegressor` with cross-validated `ParamGrid` search over `numTrees` and `maxDepth`, returning model metadata and evaluation metrics.
* **`test_job.py`**: Minimal PySpark script for verifying cluster connectivity and job submission.

### Submitting a Distributed Job with Resource Flags
Place PySpark scripts inside `spark-apps/` (bind-mounted into the containers) and submit jobs with custom resource allocations:

```bash
bash submit_job.sh main.py [DRIVER_MEMORY] [EXECUTOR_MEMORY] [SHUFFLE_PARTITIONS] [ADAPTIVE_ENABLED]
```

* **Locality Optimization:** `submit_job.sh` sets `spark.locality.wait=0s` (overriding Spark's default `3s`) to minimize task scheduling delays.
* **Benchmark Logging:** Each submission captures worker/master configuration info and appends execution times to `timings.csv`.

### Tuning Shuffle Partitions (`run_experiments.sh`)
To systematically evaluate the impact of `spark.sql.shuffle.partitions` on execution time and parallelism:
```bash
bash run_experiments.sh
```

---

## Part 2: Comparing Distributed ML vs. Simultaneous Per-Node ML

To compare training separate models concurrently on each node's local data partition against training a single distributed model on the unified dataset:

### 1. Run Simultaneous Jobs on Each Node
Execute `run_parallel.sh`, which uses `docker exec` to launch `node_job.py` simultaneously on the **Master**, **Worker 1**, and **Worker 2** containers:
```bash
bash run_parallel.sh
```
* Each node trains an independent model solely on its local slice of `spark-data/`.
* Execution times, partition row counts, and evaluation metrics are written to `results_master.csv`, `results_worker1.csv`, and `results_worker2.csv`.

### 2. Compare Against the Unified Distributed Model
Compare the per-node CSV outputs (`results_*.csv`) and Spark Web UI resource metrics against the unified distributed pipeline runs recorded in `timings.csv` (from `main.py` / `submit_job.sh`) across three dimensions:
* **Model Performance:** Evaluation metrics on unified cross-year data vs. isolated node partitions.
* **Training Time:** Wall-clock execution time of 3 concurrent local jobs vs. 1 distributed job.
* **Resource Utilization:** CPU contention and executor memory footprint observed in the Spark Web UI.

---

## Stopping the Cluster

When finished, shut down and remove the cluster containers:
```bash
docker-compose down
```

---

## Project Directory Structure

```text
Crop-Yield-Prediction-w-Spark/
│
├── spark-apps/                 # PySpark scripts/jobs (bind-mounted to containers)
│   ├── main.py                 # Part 1 entrypoint: runs ETL & ML pipelines + timing logs
│   ├── etl_pipeline.py         # Spark SQL preprocessing & grouping (area, item, year)
│   ├── ml_pipeline.py          # Temporal split, MLlib Pipeline, RandomForest & ParamGrid CV
│   ├── node_job.py             # Part 2 standalone training job executed per node
│   └── test_job.py             # Smoke-test script for Spark job submission
├── spark-data/                 # Manually partitioned datasets (bind-mounted, Git-ignored)
│   ├── master/                 # Partition 0 (Master node slice)
│   ├── worker1/                # Partition 1 (Worker 1 slice)
│   └── worker2/                # Partition 2 (Worker 2 slice)
│
├── exploration.ipynb           # Exploratory data analysis notebook
├── exploration_data.ipynb      # Additional dataset exploration notebook
├── data_setup.py               # Downloads Kaggle dataset and splits across node folders
├── data-setup-requirements.txt # Python dependencies for data setup
├── docker-compose.yml          # Spark Master & 2 Worker definitions with resource limits
├── Dockerfile                  # Spark container image with Python pre-installed
├── env.txt                     # Template for .env (worker cores & memory settings)
├── pyproject.toml              # Project metadata & dependencies
├── run_experiments.sh          # Sweeps shuffle partition settings via submit_job.sh
├── run_parallel.sh             # Launches node_job.py concurrently across all 3 nodes
├── spark_cluster_init.sh       # Builds image and starts the Spark cluster
├── submit_job.sh               # Submits Spark jobs with memory, partition, and AQE flags
├── results_master.csv          # Part 2 parallel run output for Master node
├── results_worker1.csv         # Part 2 parallel run output for Worker 1 node
├── results_worker2.csv         # Part 2 parallel run output for Worker 2 node
├── timings.csv                 # Part 1 execution benchmarks and cluster config logs
└── README.md
```