import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from src.utils.spark_session import get_spark_session
from src.utils.logger import get_logger
from src.utils.file_utils import silver_path, gold_path, ensure_dir

logger = get_logger("customer_segments")

def customer_segments(spark):

    # 1. read enriched silver table
    logger.info("Reading enriched silver table...")
    df = spark.read.parquet(silver_path("enriched"))

    # 2. calculate RFM values per customer
    # Recency   = days since last order (lower = better)
    # Frequency = total number of orders
    # Monetary  = total amount spent

    max_date = df.agg(F.max("order_date")).first()[0]

    rfm = df.groupBy("user_id").agg(
        F.datediff(F.lit(max_date), F.max("order_date")).alias("recency_days"),
        F.count("order_id").alias("frequency"),
        F.round(F.sum("total_amount"), 2).alias("monetary")
    )

    # 3. score each metric 1-3
    # recency:  low days = score 3, high days = score 1
    # frequency: high orders = score 3, low orders = score 1
    # monetary:  high spend = score 3, low spend = score 1

    r_quantiles = rfm.approxQuantile("recency_days", [0.33, 0.66], 0.01)
    f_quantiles = rfm.approxQuantile("frequency",    [0.33, 0.66], 0.01)
    m_quantiles = rfm.approxQuantile("monetary",     [0.33, 0.66], 0.01)

    rfm = rfm.withColumn(
        "r_score",
        F.when(F.col("recency_days") <= r_quantiles[0], 3)
         .when(F.col("recency_days") <= r_quantiles[1], 2)
         .otherwise(1)
    )

    rfm = rfm.withColumn(
        "f_score",
        F.when(F.col("frequency") >= f_quantiles[1], 3)
         .when(F.col("frequency") >= f_quantiles[0], 2)
         .otherwise(1)
    )

    rfm = rfm.withColumn(
        "m_score",
        F.when(F.col("monetary") >= m_quantiles[1], 3)
         .when(F.col("monetary") >= m_quantiles[0], 2)
         .otherwise(1)
    )

    # 4. combine into rfm_score
    rfm = rfm.withColumn(
        "rfm_score",
        F.col("r_score") + F.col("f_score") + F.col("m_score")
    )

    # 5. label segments based on rfm_score
    rfm = rfm.withColumn(
        "segment",
        F.when(F.col("rfm_score") >= 8, "Champion")
         .when(F.col("rfm_score") >= 6, "Loyal")
         .when(F.col("rfm_score") >= 5, "Potential")
         .when(F.col("rfm_score") >= 4, "At Risk")
         .otherwise("Lost")
    )

    # 6. segment summary
    segment_summary = rfm.groupBy("segment").agg(
        F.count("user_id").alias("customer_count"),
        F.round(F.avg("monetary"), 2).alias("avg_spend"),
        F.round(F.avg("recency_days"), 0).alias("avg_recency_days"),
        F.round(F.avg("frequency"), 1).alias("avg_orders")
    ).orderBy(F.desc("avg_spend"))

    # 7. save to gold
    rfm_path     = gold_path("rfm_scores")
    summary_path = gold_path("segment_summary")

    ensure_dir(rfm_path)
    ensure_dir(summary_path)

    rfm.write.mode("overwrite").parquet(rfm_path)
    segment_summary.write.mode("overwrite").parquet(summary_path)

    logger.info(f"Saved rfm_scores → {rfm.count()} customers")
    logger.info(f"Saved segment_summary → {segment_summary.count()} segments")

    segment_summary.show()

    return rfm.count()

def run():
    spark = get_spark_session("CustomerSegments")
    count = customer_segments(spark)
    spark.stop()
    print(f"\n✅ customer_segments done → {count:,} customers scored and segmented")

if __name__ == "__main__":
    run()