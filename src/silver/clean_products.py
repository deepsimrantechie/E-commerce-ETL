import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from pyspark.sql import functions as F
from src.utils.spark_session import get_spark_session
from src.utils.logger import get_logger
from src.utils.file_utils import bronze_path, silver_path, ensure_dir

logger = get_logger("clean_products")

def clean_products(spark):

    # 1. read from bronze
    input_path = os.path.join(bronze_path("products"), "products_raw.parquet")
    logger.info(f"Reading products from {input_path}")
    df = spark.read.parquet(input_path)

    raw_count = df.count()
    logger.info(f"Raw products count: {raw_count}")

    # 2. drop duplicates on product_id
    df = df.dropDuplicates(["product_id"])

    # 3. drop rows where key columns are null
    df = df.dropna(subset=["product_id", "name", "category", "price"])

    # 4. filter out products where price is zero or negative
    df = df.filter(F.col("price") > 0)

    # 5. filter out products where cost is more than price
    df = df.filter(F.col("cost") < F.col("price"))

    # 6. fill missing ratings with average rating
    avg_rating = df.agg(F.avg("rating")).first()[0]
    df = df.fillna({"rating": round(avg_rating, 1)})

    # 7. standardise category to title case
    df = df.withColumn("category", F.initcap(F.col("category")))

    # 8. add profit_margin column
    df = df.withColumn(
        "profit_margin",
        F.round((F.col("price") - F.col("cost")) / F.col("price") * 100, 2)
    )

    clean_count = df.count()
    logger.info(f"Clean products count: {clean_count}")
    logger.info(f"Dropped {raw_count - clean_count} bad rows")

    # 9. save to silver
    output_path = silver_path("products")
    ensure_dir(output_path)
    df.write.mode("overwrite").parquet(output_path)
    logger.info(f"Saved to {output_path}")

    return clean_count

def run():
    spark = get_spark_session("CleanProducts")
    count = clean_products(spark)
    spark.stop()
    print(f"\n✅ clean_products done → {count:,} rows saved to data/silver/products/")

if __name__ == "__main__":
    run()