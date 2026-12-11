#!/bin/bash
set -e
# TO RUN IT:
#   bash spark_cluster_init.sh

# Importing .env variables
if [ -f .env ]; then
  set -a
  source .env
  set +a
fi

echo "Using Resource Limits -> Cores: ${SPARK_WORKER_CORES:-unset} | CPUs: ${SPARK_WORKER_CPUS:-unset} | Worker RAM: ${SPARK_WORKER_MEMORY:-unset} | Container RAM: ${SPARK_CONTAINER_MEMORY:-unset}"

echo "Cleaning up old containers..."
docker-compose down --remove-orphans
docker rm -f bd-spark-master bd-spark-worker-1 bd-spark-worker-2 2>/dev/null || true

echo "Building Docker containers..."
docker-compose build

echo "Starting Spark cluster..."
docker-compose up -d

echo "Done! Spark cluster is running."