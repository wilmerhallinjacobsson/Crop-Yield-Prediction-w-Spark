import time
from concurrent.futures import ThreadPoolExecutor

from pyspark import inheritable_thread_target
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.ml.tuning import ParamGridBuilder
from pyspark.sql import functions as F

"""
The Machine Learning pipeline should inclide:

- Feature Transformations (scaling, vectorization, etc.)

- Model Training (e.g., Linear Regression, Random Forest, etc.)

- Model evaluation (e.g., RMSE, R2, etc.)
"""


def ml_pipeline(df, model_name):

    # split is done based on year
    years = sorted(row["year"] for row in df.select("year").distinct().collect())
    test_start = years[int(len(years) * 0.8)]   # last ~20% of years

    train_df = df.filter(F.col("year") < test_start)
    test_df = df.filter(F.col("year") >= test_start)

    # Shared stages: string to numeric
    area_indexer = StringIndexer(inputCol='area', outputCol='area_n', handleInvalid='keep')
    item_indexer = StringIndexer(inputCol='item', outputCol='item_n', handleInvalid='keep')

    numeric_features = ['year', 'average_rain_fall_mm_per_year', 'pesticides_tonnes', 'avg_temp']

    if model_name == "random_forest":
        # indexed categories are fine for trees
        assembler = VectorAssembler(
            inputCols=['area_n', 'item_n'] + numeric_features, outputCol='features')

        # maxBins must cover the largest number of categories
        max_categories = max(df.select(c).distinct().count() for c in ['area', 'item'])

        rf = RandomForestRegressor(
            labelCol="hg_ha_yield",
            featuresCol="features",
            maxBins=max(32, max_categories + 1),
            numTrees=100,
            maxDepth=10,
            seed=11)

        pipeline = Pipeline(stages=[area_indexer, item_indexer, assembler, rf])

        param_grid = (ParamGridBuilder()
            .addGrid(rf.numTrees, [25, 50, 100])
            .addGrid(rf.maxDepth, [5, 10, 15])
            .build())

    elif model_name == "linear_regression":
        # linear models need one-hot categories and scaled features
        ohe = OneHotEncoder(
            inputCols=['area_n', 'item_n'],
            outputCols=['area_oh', 'item_oh'],
            handleInvalid='keep')

        assembler = VectorAssembler(
            inputCols=['area_oh', 'item_oh'] + numeric_features, outputCol='raw_features')

        # withMean=False keeps the one-hot vectors sparse
        scaler = StandardScaler(inputCol='raw_features', outputCol='features', withMean=False)

        lr = LinearRegression(labelCol="hg_ha_yield", featuresCol="features", maxIter=100)

        pipeline = Pipeline(stages=[area_indexer, item_indexer, ohe, assembler, scaler, lr])

        param_grid = (ParamGridBuilder()
            .addGrid(lr.regParam, [0.0, 0.01, 0.1, 1.0])
            .addGrid(lr.elasticNetParam, [0.0, 0.5, 1.0])
            .build())

    else:
        raise ValueError(f"Unknown model_name: {model_name}")

    # Time-based CV folds
    num_folds = 3
    train_years = [y for y in years if y < test_start]
    fold_size = len(train_years) // (num_folds * 2)   # validation years per fold

    folds = []
    for i in range(num_folds):
        start = len(train_years) - (num_folds - i) * fold_size
        val_years = train_years[start:start + fold_size]

        fit_df = train_df.filter(F.col("year") < val_years[0]).cache()
        val_df = train_df.filter(F.col("year").isin(val_years)).cache()

        # Load the data into the cache before the threads start using it
        fit_df.count()
        val_df.count()

        print(f"Fold {i + 1}: train before {val_years[0]}, validate on {val_years}")
        folds.append((fit_df, val_df))

    evaluator = RegressionEvaluator(
        labelCol="hg_ha_yield",
        predictionCol="prediction",
        metricName="rmse")

    # Evaluate one set of hyperparameters on all folds
    def cross_validate(params):
        scores = []
        for fit_df, val_df in folds:
            model = pipeline.fit(fit_df, params)
            scores.append(evaluator.evaluate(model.transform(val_df)))
        return sum(scores) / len(scores), params

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(inheritable_thread_target(cross_validate), param_grid))
    cv_time = time.perf_counter() - t0

    best_score, best_params = min(results, key=lambda r: r[0])   # lowest RMSE
    print(f"[{model_name}] Best average CV RMSE:", best_score)
    print({p.name: v for p, v in best_params.items()})

    # Unload from cache
    for fit_df, val_df in folds:
        fit_df.unpersist()
        val_df.unpersist()

    # refit on all pre-test years
    t0 = time.perf_counter()
    final_pipeline = pipeline.fit(train_df, best_params)
    refit_time = time.perf_counter() - t0
    predictions_test = final_pipeline.transform(test_df)

    # Same columns for every model, so all rows fit one CSV header
    model_info = {
        "model": model_name,
        "grid": " ".join(
            f"{p.name}=" + "/".join(map(str, sorted({g[p] for g in param_grid})))
            for p in best_params),
        "best_params": " ".join(f"{p.name}={v}" for p, v in best_params.items()),
        "cv_rmse": round(best_score, 4),
        "cv_folds": num_folds,
        "cv_seconds": round(cv_time, 2),
        "refit_seconds": round(refit_time, 2),
    }

    for metric in ["r2", "rmse", "mae"]:
        score = evaluator.evaluate(predictions_test, {evaluator.metricName: metric})
        print(f"[{model_name}] Test {metric}: {score:.4f}")
        model_info[f"test_{metric}"] = round(score, 4)

    return final_pipeline, predictions_test, model_info