#!/bin/bash

# random forest kept dying so we give it more memory than linear regression

pids=()
for model in random_forest linear_regression; do
  if [ "$model" = "random_forest" ]; then
    DRIVER=2
  else
    DRIVER=1
  fi
  docker exec bd-spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --deploy-mode client \
    --driver-memory ${DRIVER}g --executor-memory 2g --executor-cores 2 \
    --conf spark.cores.max=4 \
    --conf spark.sql.shuffle.partitions=8 \
    /opt/spark-apps/unified_job_part2_2.py $model > log_unified_$model.txt 2>&1 &
  pids+=($!)
done

for pid in "${pids[@]}"; do
  wait $pid && echo "job $pid ok" || echo "job $pid FAILED"
done