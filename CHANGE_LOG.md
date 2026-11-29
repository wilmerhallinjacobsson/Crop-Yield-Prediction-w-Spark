## 2026-11-28

**TLDR:** Created the ml-pipeline and created a way to perform the experiment described in the part 2 of the assignment (running multiple training model jobs in parallel in different workers).


#### Dockerfile
I simplified the dockerfile to fetch the spark image with python built in.

#### main.py
The main.py file has been changed to run both the etl and ml pipeline.
Two functions has also been added here to save the time measure of the runs of the pipelines (and other spark related information).

#### ml_pipeline.py
It splits the data based on year for training and test set. And it splits in the same way for training and validation set for the cross-validation (making sure the val is always a later period).
I also utilize the Pipeline function/module from lab 4, where the two string columns converts to numeric and all features gets put into a vector.
I used a RandomForestRegressor arbitrarily as a simple regression model, we can obviously change this if we want.
A param_grid is also used to find the numTrees and maxDepth that perform better (resource costly, especially when performing the experiment of part 2).
It saves model_info the wanted information about the model, pipeline and result metrics and returns it.

#### etl_pipeline.py
I moved most previous code from main.py into this file to make main cleaner.
I added the preprocessing method that groups the dataset by area, item and year.

#### submit_job.sh
Running this script you can now specify driver memory, executor memory, shuffle partitions and if query execution should be adaptive.
"spark.locality.wait=0s" was also added, default is 3s, this made a substantial difference in running time.
The other changes regarding worker 1 and 2 was only made to catch the spark information of these two for saving together with the rest of the info that gets saved for each job (timings.csv will be created after first run).

#### docker-compose.yaml
I added the following environment variables: SPARK_WORKER_CORES and SPARK_WORKER_MEMORY and changed the name of previous SPARK_WORKER_MEMORY to SPARK_CONTAINER_MEMORY (changed this in the spark_cluster_init.sh also).

#### env.txt
This file's purpose is to the renamed to .env and serve as a source for environment variables (a bit easier than use export to your local system imo).


### New files added

#### node_job.py
This file is for the parallel training experiment of part 2. It is meant to be run by each node individually and is executed by the run_parallel.sh script.

#### run_experiments.sh
Just a light script to run submit_job multiple times with different number of partitions to see which one has the better time.

#### run_parallel.sh
A script that runs docker exec three times, one for each worker plus master, submiting three jobs (node_job) which is training a model with three different parts of the dataset.

#### results_master.csv, results_worker1.csv, results_worker2.csv
I leave these undeleted. These are the result of the run_parallel.sh script and contains info on number of rows given to each node, the timing of the run and so forth.

