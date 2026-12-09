from pyspark.ml.feature import VectorAssembler

from pyspark.sql import functions as F
from pyspark.ml.feature import StringIndexer
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.tuning import ParamGridBuilder

from concurrent.futures import ThreadPoolExecutor
from pyspark import inheritable_thread_target

# We still need to add linear regression

"""
The Machine Learning pipeline should inclide:

- Feature Transformations (scaling, vectorization, etc.)

- Model Training (e.g., Linear Regression, Random Forest, etc.)

- Model evaluation (e.g., RMSE, R2, etc.)
"""

def ml_pipeline(df):
    
    # split is done based on year
    years = sorted(row["year"] for row in df.select("year").distinct().collect())
    test_start = years[int(len(years) * 0.8)]   # last ~20% of years

    train_df = df.filter(F.col("year") < test_start)
    test_df = df.filter(F.col("year") >= test_start)

    # Setup for pipeline, string to numeric
    area_indexer = StringIndexer(
        inputCol='area',
        outputCol='area_n',
        handleInvalid='keep')

    item_indexer = StringIndexer(
        inputCol='item',
        outputCol='item_n',
        handleInvalid='keep')


    required_features = ['area_n', 'item_n', 'year', 'average_rain_fall_mm_per_year','pesticides_tonnes', 'avg_temp']
    vector_assembler = VectorAssembler(inputCols=required_features, outputCol='features')
    
    # maxBins must cover the largest number of categories
    max_categories = max(df.select(c).distinct().count() for c in ['area', 'item'])

    rf_model = RandomForestRegressor(
        labelCol="hg_ha_yield", 
        featuresCol="features", 
        maxBins=max(32, max_categories + 1),
        numTrees=100,
        maxDepth=10,
        seed=11)

    pipeline = Pipeline(stages=[area_indexer, item_indexer, vector_assembler, rf_model])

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
    
    # Hyper parameter search grid
    param_grid = (ParamGridBuilder() 
        .addGrid(rf_model.numTrees, [50]) 
        .addGrid(rf_model.maxDepth, [5, 10, 15]) 
        .build())
    
    evaluator = RegressionEvaluator(
        labelCol="hg_ha_yield", 
        predictionCol="prediction", 
        metricName="rmse")

    # Cross-validation function to evaluate a set of hyperparameters on all folds
    def cross_validate(params):
        scores = []
        for fit_df, val_df in folds:
            model = pipeline.fit(fit_df, params)
            scores.append(evaluator.evaluate(model.transform(val_df)))
        return sum(scores) / len(scores), params
    
    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(inheritable_thread_target(cross_validate), param_grid))

    best_score, best_params = min(results, key=lambda r: r[0])   # lowest RMSE
    print("Best average CV RMSE:", best_score)
    print({p.name: v for p, v in best_params.items()})
    
    # Unload from cache
    for fit_df, val_df in folds:
        fit_df.unpersist()
        val_df.unpersist()

    # refit on all pre-test years
    final_pipeline = pipeline.fit(train_df, best_params)   
    predictions_test = final_pipeline.transform(test_df)
    
    # record the search of hyperparameters
    best_rf = final_pipeline.stages[-1]
    model_info = {
        "grid_num_trees": ";".join(map(str, sorted({p[rf_model.numTrees] for p in param_grid}))),
        "grid_max_depth": ";".join(map(str, sorted({p[rf_model.maxDepth] for p in param_grid}))),
        "best_num_trees": best_rf.getOrDefault("numTrees"),
        "best_max_depth": best_rf.getOrDefault("maxDepth"),
        "cv_rmse": round(best_score, 4),
        "cv_folds": num_folds,
    }

    for metric in ["r2", "rmse", "mae"]:
        score = evaluator.evaluate(predictions_test, {evaluator.metricName: metric})
        print(f"Test {metric}: {score:.4f}")
        model_info[f"test_{metric}"] = round(score, 4)

    return final_pipeline, predictions_test, model_info