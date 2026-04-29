import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from pyspark.sql import functions as F
from src.utils.spark_session import get_spark_session
from src.utils.logger import get_logger
from src.utils.file_utils import bronze_path, silver_path, ensure_dir

logger = get_logger("clean_orders")

def clean_orders(spark):

    # 1. read from bronze
    input_path = os.path.join(bronze_path("orders"), "orders_raw.parquet")
    logger.info(f"Reading orders from {input_path}")
    df = spark.read.parquet(input_path)

    raw_count = df.count()
    logger.info(f"Raw orders count: {raw_count}")

    # 2. drop duplicates on order_id
    df = df.dropDuplicates(["order_id"])

    # 3. drop rows where key columns are null
    df = df.dropna(subset=["order_id", "user_id", "product_id"])

    # 4. fix order_date to proper timestamp
    df = df.withColumn("order_date", F.to_timestamp("order_date"))

    # 5. filter out bad total_amount
    df = df.filter(F.col("total_amount") > 0)

    # 6. add is_returned column
    df = df.withColumn(
        "is_returned",
        F.when(F.col("status") == "returned", True).otherwise(False)
    )

    clean_count = df.count()
    logger.info(f"Clean orders count: {clean_count}")
    logger.info(f"Dropped {raw_count - clean_count} bad rows")

    # 7. save to silver
    output_path = silver_path("orders")
    ensure_dir(output_path)
    df.write.mode("overwrite").parquet(output_path)
    logger.info(f"Saved to {output_path}")

    return clean_count

def run():
    spark = get_spark_session("CleanOrders")
    count = clean_orders(spark)
    spark.stop()
    print(f"\n✅ clean_orders done → {count:,} rows saved to data/silver/orders/")

if __name__ == "__main__":
    run()