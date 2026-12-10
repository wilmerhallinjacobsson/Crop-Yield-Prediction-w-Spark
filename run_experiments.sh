#!/bin/bash
set -e

# This is for part 1 of the task.

for run in 1 2 3; do
  # Baseline: 200 partitions with adaptive execution on
  bash submit_job.sh main.py 2 2 200 true

  for partitions in 2 4 8 16 200; do
    bash submit_job.sh main.py 2 2 $partitions false
  done
done