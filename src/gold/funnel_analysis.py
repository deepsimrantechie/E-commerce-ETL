import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from pyspark.sql import functions as F
from src.utils.spark_session import get_spark_session
from src.utils.logger import get_logger
from src.utils.file_utils import bronze_path, gold_path, ensure_dir

logger = get_logger("funnel_analysis")

def funnel_analysis(spark):

    # 1. read raw events from bronze
    input_path = os.path.join(bronze_path("events"), "events_raw.parquet")
    logger.info(f"Reading events from {input_path}")
    df = spark.read.parquet(input_path)
    logger.info(f"Total events: {df.count()}")

    # 2. count unique users at each funnel step
    funnel_steps = ["page_view", "product_view", "add_to_cart", "checkout", "purchase"]

    records = []
    for step in funnel_steps:
        count = df.filter(F.col("event_type") == step) \
                  .select("user_id") \
                  .distinct() \
                  .count()
        records.append((step, count))

    # 3. create funnel dataframe
    funnel_df = spark.createDataFrame(records, ["funnel_step", "unique_users"])

    # 4. add step order column for sorting
    funnel_df = funnel_df.withColumn(
        "step_order",
        F.when(F.col("funnel_step") == "page_view",    1)
         .when(F.col("funnel_step") == "product_view", 2)
         .when(F.col("funnel_step") == "add_to_cart",  3)
         .when(F.col("funnel_step") == "checkout",     4)
         .when(F.col("funnel_step") == "purchase",     5)
    ).orderBy("step_order")

    # 5. add conversion rate vs first step
    total_users = records[0][1]
    funnel_df = funnel_df.withColumn(
        "conversion_rate_pct",
        F.round(F.col("unique_users") / total_users * 100, 2)
    )

    # 6. device breakdown per event type
    device_breakdown = df.groupBy("event_type", "device").agg(
        F.count("event_id").alias("event_count")
    ).orderBy("event_type", F.desc("event_count"))

    # 7. save to gold
    funnel_path  = gold_path("funnel")
    device_path  = gold_path("device_breakdown")

    ensure_dir(funnel_path)
    ensure_dir(device_path)

    funnel_df.write.mode("overwrite").parquet(funnel_path)
    device_breakdown.write.mode("overwrite").parquet(device_path)

    logger.info(f"Saved funnel → {funnel_df.count()} steps")
    logger.info(f"Saved device_breakdown → {device_breakdown.count()} rows")

    funnel_df.show()

    return funnel_df.count()

def run():
    spark = get_spark_session("FunnelAnalysis")
    count = funnel_analysis(spark)
    spark.stop()
    print(f"\n✅ funnel_analysis done → saved to data/gold/funnel/")

if __name__ == "__main__":
    run()