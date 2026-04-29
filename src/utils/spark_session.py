from pyspark.sql import SparkSession

def get_spark_session(app_name="EcommercePipeline"):
    spark = SparkSession.builder \
        .appName(app_name) \
        .master("local[*]") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    return spark