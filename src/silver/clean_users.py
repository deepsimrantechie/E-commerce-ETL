import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from pyspark.sql import functions as F
from src.utils.spark_session import get_spark_session
from src.utils.logger import get_logger
from src.utils.file_utils import bronze_path, silver_path, ensure_dir

logger = get_logger("clean_users")

def clean_users(spark):

    # 1. read from bronze
    input_path = os.path.join(bronze_path("users"), "users_raw.parquet")
    logger.info(f"Reading users from {input_path}")
    df = spark.read.parquet(input_path)

    raw_count = df.count()
    logger.info(f"Raw users count: {raw_count}")

    # 2. drop duplicates on user_id
    df = df.dropDuplicates(["user_id"])

    # 3. drop rows where key columns are null
    df = df.dropna(subset=["user_id", "email", "name"])

    # 4. validate email — must contain @ symbol
    df = df.filter(F.col("email").contains("@"))

    # 5. standardise country to uppercase
    # e.g. "us" → "US"
    df = df.withColumn("country", F.upper(F.col("country")))

    # 6. standardise tier to lowercase
    # e.g. "Gold" → "gold"
    df = df.withColumn("tier", F.lower(F.col("tier")))

    # 7. filter out users with unrealistic age
    df = df.filter((F.col("age") >= 18) & (F.col("age") <= 100))

    # 8. fix joined_at to proper timestamp
    df = df.withColumn("joined_at", F.to_timestamp("joined_at"))

    # 9. add age_group column
    df = df.withColumn(
        "age_group",
        F.when(F.col("age") < 25, "18-24")
         .when(F.col("age") < 35, "25-34")
         .when(F.col("age") < 45, "35-44")
         .when(F.col("age") < 55, "45-54")
         .otherwise("55+")
    )

    clean_count = df.count()
    logger.info(f"Clean users count: {clean_count}")
    logger.info(f"Dropped {raw_count - clean_count} bad rows")

    # 10. save to silver
    output_path = silver_path("users")
    ensure_dir(output_path)
    df.write.mode("overwrite").parquet(output_path)
    logger.info(f"Saved to {output_path}")

    return clean_count

def run():
    spark = get_spark_session("CleanUsers")
    count = clean_users(spark)
    spark.stop()
    print(f"\n✅ clean_users done → {count:,} rows saved to data/silver/users/")

if __name__ == "__main__":
    run()