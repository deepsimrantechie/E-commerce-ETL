import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from pyspark.sql import functions as F
from src.utils.spark_session import get_spark_session
from src.utils.logger import get_logger
from src.utils.file_utils import silver_path, gold_path, ensure_dir

logger = get_logger("kpi_aggregates")

def kpi_aggregates(spark):

    # 1. read enriched silver table
    logger.info("Reading enriched silver table...")
    df = spark.read.parquet(silver_path("enriched"))
    logger.info(f"Enriched rows: {df.count()}")

    # 2. overall KPIs by month and year
    monthly_kpis = df.groupBy("order_year", "order_month").agg(
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.count("order_id").alias("total_orders"),
        F.round(F.avg("total_amount"), 2).alias("avg_order_value"),
        F.round(F.sum("order_profit"), 2).alias("total_profit"),
        F.countDistinct("user_id").alias("unique_customers")
    ).orderBy("order_year", "order_month")

    # 3. KPIs by category
    category_kpis = df.groupBy("category").agg(
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.count("order_id").alias("total_orders"),
        F.round(F.avg("profit_margin"), 2).alias("avg_profit_margin"),
        F.round(F.sum("order_profit"), 2).alias("total_profit")
    ).orderBy(F.desc("total_revenue"))

    # 4. KPIs by customer tier
    tier_kpis = df.groupBy("tier").agg(
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.count("order_id").alias("total_orders"),
        F.round(F.avg("total_amount"), 2).alias("avg_order_value"),
        F.countDistinct("user_id").alias("unique_customers")
    ).orderBy(F.desc("total_revenue"))

    # 5. save all 3 aggregations to gold
    monthly_path  = gold_path("monthly_kpis")
    category_path = gold_path("category_kpis")
    tier_path     = gold_path("tier_kpis")

    ensure_dir(monthly_path)
    ensure_dir(category_path)
    ensure_dir(tier_path)

    monthly_kpis.write.mode("overwrite").parquet(monthly_path)
    category_kpis.write.mode("overwrite").parquet(category_path)
    tier_kpis.write.mode("overwrite").parquet(tier_path)

    logger.info(f"Saved monthly_kpis  → {monthly_kpis.count()} rows")
    logger.info(f"Saved category_kpis → {category_kpis.count()} rows")
    logger.info(f"Saved tier_kpis     → {tier_kpis.count()} rows")

    return monthly_kpis.count()

def run():
    spark = get_spark_session("KPIAggregates")
    count = kpi_aggregates(spark)
    spark.stop()
    print(f"\n✅ kpi_aggregates done → {count} monthly KPI rows saved to data/gold/")

if __name__ == "__main__":
    run()