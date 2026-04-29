import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from pyspark.sql import functions as F
from src.utils.spark_session import get_spark_session
from src.utils.logger import get_logger
from src.utils.file_utils import silver_path, ensure_dir

logger = get_logger("enrich")

def enrich(spark):

    # 1. read all 3 cleaned silver tables
    logger.info("Reading cleaned silver tables...")
    orders   = spark.read.parquet(silver_path("orders"))
    products = spark.read.parquet(silver_path("products"))
    users    = spark.read.parquet(silver_path("users"))

    logger.info(f"Orders: {orders.count()} rows")
    logger.info(f"Products: {products.count()} rows")
    logger.info(f"Users: {users.count()} rows")

    # 2. join orders with products — alias name to product_name before joining
    df = orders.join(
        products.select(
            "product_id",
            F.col("name").alias("product_name"),
            "category",
            "cost",
            "profit_margin"
        ),
        on="product_id",
        how="left"
    )

    # 3. join with users — alias name to user_name before joining
    df = df.join(
        users.select(
            "user_id",
            F.col("name").alias("user_name"),
            "country",
            "tier",
            "age_group",
            "is_active"
        ),
        on="user_id",
        how="left"
    )

    # 4. add profit column per order
    df = df.withColumn(
        "order_profit",
        F.round(F.col("total_amount") - (F.col("cost") * F.col("quantity")), 2)
    )

    # 5. add order_year and order_month for easy aggregation later
    df = df.withColumn("order_year",  F.year("order_date"))
    df = df.withColumn("order_month", F.month("order_date"))

    # 6. filter only completed and shipped orders
    df = df.filter(F.col("status").isin(["completed", "shipped"]))

    enriched_count = df.count()
    logger.info(f"Enriched table: {enriched_count} rows")

    # 7. save to silver/enriched
    output_path = silver_path("enriched")
    ensure_dir(output_path)
    df.write.mode("overwrite").parquet(output_path)
    logger.info(f"Saved enriched table to {output_path}")

    return enriched_count

def run():
    spark = get_spark_session("Enrich")
    count = enrich(spark)
    spark.stop()
    print(f"\n✅ enrich done → {count:,} rows saved to data/silver/enriched/")

if __name__ == "__main__":
    run()