import os
import sys
from datetime import datetime

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from pyspark.sql import functions as F
from src.utils.spark_session import get_spark_session
from src.utils.logger import get_logger
from src.utils.file_utils import bronze_path, ensure_dir

logger = get_logger("ingest_to_bronze")

def ingest_entity(spark, entity):
    
    # 1. read from the raw parquet file
    input_path = os.path.join(bronze_path(entity), f"{entity}_raw.parquet")
    df = spark.read.parquet(input_path)
    
    # 2. add metadata columns
    df = df.withColumn("load_date", F.lit(datetime.now().strftime("%Y-%m-%d"))) \
           .withColumn("source", F.lit("simulate_data")) \
           .withColumn("is_processed", F.lit(False))
    
    # 3. write to a NEW path — not the same file we read from
    output_path = os.path.join(bronze_path(entity), "enriched")
    ensure_dir(output_path)
    df.write.mode("overwrite").parquet(output_path)
    
    row_count = df.count()
    logger.info(f"{entity} → {row_count} rows ingested")
    
    return row_count

def run():
    spark = get_spark_session("BronzeIngestion")
    
    entities = ["users", "products", "orders", "events"]
    counts = {}
    
    for entity in entities:
        counts[entity] = ingest_entity(spark, entity)
    
    spark.stop()
    
    print("\n✅ Bronze ingestion complete!")
    for entity, count in counts.items():
        print(f"   {entity:<12} → {count:,} rows")

if __name__ == "__main__":
    run()