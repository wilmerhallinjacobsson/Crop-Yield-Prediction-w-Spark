from pyspark.sql.types import *

# inspired from https://www.dataquest.io/blog/build-your-first-etl-pipeline-with-pyspark/

def etl_pipeline(spark):
    # Initialize Spark
    print("Spark session created")

    # Extract
    raw_df = extract_all_data(spark)
    print(f"Extracted {raw_df.count()} raw records")

    pre_df = preprocessing(spark, raw_df)
    print(f"Filtered to {pre_df.count()} during pre-processing")

    part_df = repartition(spark, pre_df).cache()
    print(f"Extracted {part_df.count()} partitioned records")
    
    return part_df


def extract_yield_data(spark, input_path):
    """Reads yield CSV file """

    print(f"Reading crop yield data from {input_path}")

    # Data schema
    # Columns: Area, Item, Year, hg/ha_yield, average_rain_fall_mm_per_year, pesticides_tonnes, avg_temp
    expected_schema = StructType([
            StructField('area', StringType(), True),
            StructField('item', StringType(), True),
            StructField('year', ShortType(), True), 
            StructField('hg_ha_yield', IntegerType(), True),
            StructField('average_rain_fall_mm_per_year', FloatType() , True),
            StructField('pesticides_tonnes', FloatType(), True),
            StructField('avg_temp', FloatType() , True)
            ])
    
    df = spark.read.csv(
        input_path,
        header=True,
        schema=expected_schema,
        mode="PERMISSIVE" # mode=PERMISSIVE mode tells Spark to be lenient with malformed data. When it encounters rows that don't match the schema, it sets unparseable fields to null instead of crashing the entire job
    )

    print(f"Read {df.count()} rows from {input_path}")

    return df

def extract_all_data(spark):
    """Combine data from multiple sources"""

    # Read each partitioned csv file into df 
    df1 = extract_yield_data(spark, "/opt/spark-data/master/data_0.csv")
    df2 = extract_yield_data(spark, "/opt/spark-data/worker1/data_1.csv")
    df3 = extract_yield_data(spark, "/opt/spark-data/worker2/data_2.csv")

    # Unify all the df
    unified_df = df1.union(df2).union(df3) # New RDD

    print(f"Unified dataset has {unified_df.count()} rows")
  
    return unified_df


# Addressing the SQL side of repartioning.
def repartition(spark, raw_df):
    raw_df.createOrReplaceTempView("raw_yield")
    repart_df = spark.sql("SELECT /*+ REPARTITION(8) */ * FROM raw_yield")
    print(f"Repartitioned dataset has {repart_df.rdd.getNumPartitions()} partitions")
    return repart_df

# Simpler preprocessing for now, it removes duplicates and returns a new dataframe with distinct rows.
"""
def preprocessing(spark, df):
    df.createOrReplaceTempView("temp_view")
    return spark.sql("SELECT DISTINCT * FROM temp_view")
"""

# preprocessing
# removing duplicated rows (should be one occurence of each area + item + year)
def preprocessing(spark, df):
    df.createOrReplaceTempView("temp_view")
    new_df = spark.sql("SELECT area, item, year, AVG(hg_ha_yield) as hg_ha_yield, AVG(average_rain_fall_mm_per_year) as average_rain_fall_mm_per_year, AVG(pesticides_tonnes) as pesticides_tonnes, AVG(avg_temp) as avg_temp " +
                       "FROM temp_view GROUP BY area, item, year")
    
    return new_df

