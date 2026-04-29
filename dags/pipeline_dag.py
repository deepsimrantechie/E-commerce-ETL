import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from src.ingestion.simulate_data import run as ingest_run
from src.bronze.ingest_to_bronze import run as bronze_run
from src.silver.clean_orders import run as clean_orders_run
from src.silver.clean_products import run as clean_products_run
from src.silver.clean_users import run as clean_users_run
from src.silver.enrich import run as enrich_run
from src.gold.kpi_aggregates import run as kpi_run
from src.gold.funnel_analysis import run as funnel_run
from src.gold.customer_segments import run as segments_run

# default settings for all tasks
default_args = {
    "owner": "simran",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

# define the DAG
with DAG(
    dag_id="ecommerce_pipeline",
    default_args=default_args,
    description="End to end ecommerce data pipeline",
    catchup=False,
    tags=["ecommerce", "pipeline"]
) as dag:

    # task 1 — generate data
    t1 = PythonOperator(
        task_id="simulate_data",
        python_callable=ingest_run
    )

    # task 2 — bronze ingestion
    t2 = PythonOperator(
        task_id="ingest_to_bronze",
        python_callable=bronze_run
    )

    # task 3 — silver cleaning
    t3 = PythonOperator(
        task_id="clean_orders",
        python_callable=clean_orders_run
    )

    t4 = PythonOperator(
        task_id="clean_products",
        python_callable=clean_products_run
    )

    t5 = PythonOperator(
        task_id="clean_users",
        python_callable=clean_users_run
    )

    # task 4 — silver enrichment
    t6 = PythonOperator(
        task_id="enrich",
        python_callable=enrich_run
    )

    # task 5 — gold aggregations
    t7 = PythonOperator(
        task_id="kpi_aggregates",
        python_callable=kpi_run
    )

    t8 = PythonOperator(
        task_id="funnel_analysis",
        python_callable=funnel_run
    )

    t9 = PythonOperator(
        task_id="customer_segments",
        python_callable=segments_run
    )

    # define order — left >> right means left runs first
    t1 >> t2 >> [t3, t4, t5] >> t6 >> [t7, t8, t9]