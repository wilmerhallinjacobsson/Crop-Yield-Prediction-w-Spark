#!/bin/bash
nodes=(master worker1 worker2)
pids=()

# For running node_job.py
# addressing Part 2, task 1

for node in "${nodes[@]}"; do
  docker exec bd-spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --deploy-mode client \
    --driver-memory 1g --executor-memory 2g --executor-cores 2 \
    --conf spark.cores.max=2 \
    --conf spark.sql.shuffle.partitions=8 \
    /opt/spark-apps/node_job.py $node > log_$node.txt 2>&1 &   # & runs it in the background
  pids+=($!)
done

for i in 0 1 2; do
  wait ${pids[$i]}
  echo "${nodes[$i]} finished with exit code $?"
done