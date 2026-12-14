# Crop Yield Prediction with Apache Spark

A collaborative university project for **Big Data Analytics on Cloud Computing Infrastructures**, using containerized Apache Spark via Docker for distributed ETL, Spark MLlib model training, resource tuning, and concurrent workload analysis.

The dataset is sourced from Kaggle: [Crop Yield Prediction Dataset](https://www.kaggle.com/datasets/patelris/crop-yield-prediction-dataset/data) (`yield_df.csv`).

---

## Project Scenarios

1. **Part 1 — Distributed Data Processing, MLlib Pipeline & Resource Tuning:**
   * **Dockerized Spark Cluster (`docker-compose.yml`, `Dockerfile`):** 1 Spark Master (`bd-spark-master`) and 2 Spark Workers (`bd-spark-worker-1`, `bd-spark-worker-2`) built on `apache/spark:python3` with `numpy` installed and per-worker CPU/memory limits.
   * **Manual Data Splitting & Unified Loading (`data_setup.py`, `etl_pipeline.py`):** Splits `yield_df.csv` evenly across `spark-data/master/data_0.csv`, `spark-data/worker1/data_1.csv`, and `spark-data/worker2/data_2.csv`, then unions, hash-repartitions (`8` partitions by `area, item, year`), caches, and deduplicates/aggregates records via Spark SQL.
   * **Dual-Model Spark MLlib Pipeline (`ml_pipeline.py`):** Uses a chronological 80/20 year-based train/test split and 3-fold expanding-window temporal cross-validation (`ThreadPoolExecutor`) to tune and evaluate both **Random Forest** and **Linear Regression** models on `r2`, `rmse`, and `mae`.
   * **Resource Tuning & Benchmarking (`main.py`, `submit_job.sh`, `run_experiments.sh`):** Tunes driver/executor memory, executor cores, `spark.sql.shuffle.partitions`, Adaptive Query Execution (AQE), and `spark.locality.wait=0s`, logging execution timings, metrics, and live cluster/Docker resource metadata to `spark-apps/timings.csv`.

2. **Part 2 — Concurrent Workload Comparison:**
   * **Task 1 — Simultaneous Per-Node Jobs (`run_parallel.sh`, `node_job.py`):** Submits three concurrent Spark jobs targeting the isolated `master`, `worker1`, and `worker2` data partitions. Each job trains both Random Forest and Linear Regression on its local slice and writes results to `spark-apps/results_<node>.csv` (logs in `log_<node>.txt`).
   * **Task 2 — Simultaneous Distributed Jobs on Unified Data (`run_unified.sh`, `unified_job_part2_2.py`):** Submits two concurrent distributed Spark jobs on the full unified dataset—one for Random Forest and one for Linear Regression—sharing the cluster simultaneously and writing results to `spark-apps/results_unified_<model>.csv` (logs in `log_unified_<model>.txt`).

---

## Prerequisites

1. **Docker Desktop** (running before executing cluster scripts).
2. **Python >= 3.12** (for running `data_setup.py` locally).
3. **Bash shell:** Native terminal on macOS/Linux, or Git Bash / WSL on Windows.

---

## Getting Started

### 1. Optional Resource Configuration (`.env`)

`docker-compose.yml` uses sensible defaults out of the box. To customize worker CPU and memory allocations, create a `.env` file in the project root:

```env
# Worker 1
W1_CORES=1
W1_MEMORY=1G
W1_CPUS=1.5
W1_CONTAINER_MEMORY=2G

# Worker 2
W2_CORES=1
W2_MEMORY=1G
W2_CPUS=1.5
W2_CONTAINER_MEMORY=2G
```

| Variable | Default | Description |
| :--- | :--- | :--- |
| `W1_CORES` / `W2_CORES` | `1` | Spark worker core pool (`SPARK_WORKER_CORES`) |
| `W1_MEMORY` / `W2_MEMORY` | `1G` | Spark worker executor memory pool (`SPARK_WORKER_MEMORY`) |
| `W1_CPUS` / `W2_CPUS` | `1.5` | Docker container CPU limit |
| `W1_CONTAINER_MEMORY` / `W2_CONTAINER_MEMORY` | `2G` | Docker container RAM limit |

> **Note for Part 2:** `run_parallel.sh` and `run_unified.sh` request `2g` executor memory and `2` executor cores per job, so increase `W1_*` / `W2_*` in `.env` accordingly when running concurrent Part 2 experiments.

### 2. Dataset Setup (Manual Splitting Across Nodes)

Raw CSV data is not tracked in Git. Download and split `yield_df.csv` into three equal partitions:

#### A. Configure Kaggle Credentials (One-time)
1. Go to [kaggle.com/settings](https://www.kaggle.com/settings) and create an API token under the **API** section.
2. Save your credentials under `~/.kaggle/` (e.g., `~/.kaggle/access_token` or `~/.kaggle/kaggle.json` with `chmod 600`).

#### B. Create a Virtual Environment & Install Dependencies
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r data-setup-requirements.txt
```

#### C. Download & Split the Dataset
```bash
python data_setup.py
```

This creates:
* `spark-data/master/data_0.csv`
* `spark-data/worker1/data_1.csv`
* `spark-data/worker2/data_2.csv`

---

## Spark Cluster Setup & Monitoring

### Start the Cluster
Builds the Docker image, cleans up old containers, and starts the Master and both Worker containers in detached mode:

```bash
bash spark_cluster_init.sh
```

### Verify Cluster Connectivity (Optional)
Run the smoke-test job to confirm job submission works:

```bash
bash submit_job.sh test_job.py
```

### Monitor via Spark Web UIs
* **Spark Master Web UI:** [http://localhost:8080](http://localhost:8080) (workers, core/memory usage, running & completed applications)
* **Spark Application Web UI:** [http://localhost:4040](http://localhost:4040) (active job stages, tasks, and DAGs while a job is running)
* **Spark Master RPC:** `spark://spark-master:7077` (port `7077`)

---

## Part 1: Distributed ETL, ML Pipeline & Resource Tuning

### Pipeline Details (`spark-apps/`)
* **`etl_pipeline.py`**:
  * Reads all three CSV partitions with an explicit schema (`area`, `item`, `year`, `hg_ha_yield`, `average_rain_fall_mm_per_year`, `pesticides_tonnes`, `avg_temp`) in `PERMISSIVE` mode and unions them.
  * Hash-repartitions into `8` partitions by `(area, item, year)` using a Spark SQL `/*+ REPARTITION(8, area, item, year) */` hint and caches the result.
  * Deduplicates records via `GROUP BY area, item, year`, averaging the numeric target and feature columns.
* **`ml_pipeline.py`**:
  * **Train/Test Split:** Chronological split on distinct `year` values (first ~80% for training, last ~20% for testing).
  * **Random Forest (`random_forest`):** `StringIndexer` (`area`, `item`) → `VectorAssembler` → `RandomForestRegressor` (`seed=11`). Grid search over `numTrees ∈ {25, 50, 100}` and `maxDepth ∈ {5, 10, 15}`.
  * **Linear Regression (`linear_regression`):** `StringIndexer` → `OneHotEncoder` → `VectorAssembler` → `StandardScaler(withMean=False)` → `LinearRegression(maxIter=100)`. Grid search over `regParam ∈ {0.0, 0.01, 0.1, 1.0}` and `elasticNetParam ∈ {0.0, 0.5, 1.0}`.
  * **Validation & Evaluation:** 3-fold time-based expanding-window CV executed concurrently via `ThreadPoolExecutor(max_workers=2)` (selecting lowest average CV RMSE), followed by a full training refit and test-set scoring (`r2`, `rmse`, `mae`).
* **`main.py`**:
  * Runs `etl_pipeline` once, then sequentially trains and evaluates both `random_forest` and `linear_regression`.
  * Queries `http://spark-master:8080/json/` and Docker worker limits (`spark.experiment.worker1` / `worker2`) and appends one row per model to `spark-apps/timings.csv`.

### Submitting a Job with Custom Resources
```bash
bash submit_job.sh <JOB_NAME.py> [DRIVER_MEM_GB] [EXECUTOR_MEM_GB] [SHUFFLE_PARTITIONS] [ADAPTIVE_ENABLED] [EXECUTOR_CORES] [TOTAL_EXECUTOR_CORES]
```

**Defaults:** `DRIVER_MEM_GB=2`, `EXECUTOR_MEM_GB=1`, `SHUFFLE_PARTITIONS=200`, `ADAPTIVE_ENABLED=true`, `EXECUTOR_CORES=1`, `TOTAL_EXECUTOR_CORES=4`, `spark.locality.wait=0s`.

**Example:**
```bash
bash submit_job.sh main.py 2 2 8 false 2 4
```

### Running the Shuffle Partition Benchmark (`run_experiments.sh`)
Executes 3 repeated trials comparing the AQE-enabled baseline (`200` shuffle partitions, `adaptive=true`) against fixed shuffle partition counts (`2`, `4`, `8`, `16`, `200` with `adaptive=false`) using `2g` driver and `2g` executor memory:

```bash
bash run_experiments.sh
```

Results accumulate in `spark-apps/timings.csv`.

---

## Part 2: Concurrent Machine Learning Experiments

### Task 1: Simultaneous Per-Node ML Jobs (`run_parallel.sh`)
Launches three concurrent `spark-submit` jobs (`node_job.py`) for `master`, `worker1`, and `worker2` (`1g` driver, `2g` executor, `2` executor cores, `spark.cores.max=2`, `8` shuffle partitions):

```bash
bash run_parallel.sh
```

* Each job loads only its assigned CSV partition, runs preprocessing/repartitioning, and trains both `random_forest` and `linear_regression`.
* **Outputs:** `spark-apps/results_master.csv`, `spark-apps/results_worker1.csv`, `spark-apps/results_worker2.csv`.
* **Logs:** `log_master.txt`, `log_worker1.txt`, `log_worker2.txt`.

### Task 2: Simultaneous Distributed ML Jobs on the Unified Dataset (`run_unified.sh`)
Launches two concurrent distributed `spark-submit` jobs (`unified_job_part2_2.py`) sharing the cluster on the full unified dataset—`random_forest` (`2g` driver) and `linear_regression` (`1g` driver)—each with `2g` executor memory, `2` executor cores, `spark.cores.max=4`, and `8` shuffle partitions:

```bash
bash run_unified.sh
```

* **Outputs:** `spark-apps/results_unified_random_forest.csv`, `spark-apps/results_unified_linear_regression.csv`.
* **Logs:** `log_unified_random_forest.txt`, `log_unified_linear_regression.txt`.

---

## Stopping the Cluster

Shut down and remove all Spark containers and the bridge network:

```bash
docker-compose down
```

---

## Project Directory Structure

```text
Crop-Yield-Prediction-w-Spark/
├── spark-apps/                            # Bind-mounted to /opt/spark-apps inside containers
│   ├── etl_pipeline.py                    # Schema extraction, union, hash repartitioning, SQL deduplication
│   ├── ml_pipeline.py                     # Temporal split/CV, Random Forest & Linear Regression pipelines
│   ├── main.py                            # Part 1 entrypoint: ETL + both models + resource/timing logging
│   ├── node_job.py                        # Part 2 Task 1: single-partition training job for both models
│   ├── unified_job_part2_2.py             # Part 2 Task 2: unified-dataset job for a selected model
│   ├── test_job.py                        # Minimal cluster connectivity smoke test
│   ├── timings.csv                        # Generated: Part 1 benchmarks & cluster resource logs
│   ├── results_<node>.csv                 # Generated: Part 2 Task 1 per-node results
│   └── results_unified_<model>.csv        # Generated: Part 2 Task 2 concurrent unified results
├── spark-data/                            # Bind-mounted to /opt/spark-data (Git-ignored)
│   ├── master/data_0.csv                  # Partition 0
│   ├── worker1/data_1.csv                 # Partition 1
│   └── worker2/data_2.csv                 # Partition 2
├── Dockerfile                             # apache/spark:python3 + numpy
├── docker-compose.yml                     # 1 Master + 2 Workers with W1_*/W2_* resource limits
├── data_setup.py                          # Downloads yield_df.csv via kagglehub and splits into 3 parts
├── data-setup-requirements.txt            # Local Python dependencies (kagglehub, pandas, pyspark)
├── pyproject.toml                         # Project metadata (Python >= 3.12)
├── spark_cluster_init.sh                  # Rebuilds and launches the Spark Docker cluster
├── submit_job.sh                          # Submits Spark jobs with resource, AQE & locality settings
├── run_experiments.sh                     # Part 1 shuffle-partition and AQE benchmark sweep
├── run_parallel.sh                        # Part 2 Task 1 concurrent per-node launcher
├── run_unified.sh                         # Part 2 Task 2 concurrent unified-model launcher
├── exploration.ipynb                      # Exploratory data analysis notebook
├── exploration_data.ipynb                 # Additional dataset exploration notebook
├── log_*.txt                              # Captured stdout/stderr logs from Part 2 parallel runs
├── CHANGE_LOG.md                          # Development change log
└── README.md
```
