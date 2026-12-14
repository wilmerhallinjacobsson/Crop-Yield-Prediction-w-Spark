#!/bin/bash
set -e

# TO RUN IT:
#   bash submit_job.sh [JOB_NAME.py] [DRIVER_MEMORY] [EXECUTOR_MEMORY] [SHUFFLE_PARTITIONS] [ADAPTIVE_QUERY_EXECUTION] [EXECUTOR_CORES]
#
# ex. bash submit_job.sh main.py 1 1 200 true 1

FORMAT='{{.HostConfig.NanoCpus}}/{{.HostConfig.Memory}}'
W1=$(docker inspect bd-spark-worker-1 --format "$FORMAT")
W2=$(docker inspect bd-spark-worker-2 --format "$FORMAT")

echo "Submitting job to spark cluster..."
docker exec bd-spark-master /opt/spark/bin/spark-submit \
--master spark://spark-master:7077 --deploy-mode client \
--driver-memory ${2:-2}g --executor-memory ${3:-1}g \
--executor-cores ${6:-1} \
--total-executor-cores ${7:-4} \
--conf spark.sql.shuffle.partitions=${4:-200} \
--conf spark.sql.adaptive.enabled=${5:-true} \
--conf spark.locality.wait=0s \
--conf spark.experiment.worker1=$W1 \
--conf spark.experiment.worker2=$W2 \
/opt/spark-apps/$1

echo "Done. Spark job is finished!"