# 🛒 E-Commerce Data Engineering Pipeline

> An end-to-end production-grade data pipeline built with **PySpark**, **Apache Airflow**, **Medallion Architecture**, and **Streamlit** — simulating a real-world e-commerce analytics platform from raw data ingestion to business intelligence dashboards.

---

## 📌 Table of Contents

- [Project Overview](#-project-overview)
- [Architecture](#-architecture)
- [Tech Stack](#-tech-stack)
- [Project Structure](#-project-structure)
- [Data Model](#-data-model)
- [Pipeline Layers](#-pipeline-layers)
  - [Bronze Layer](#-bronze-layer---raw-ingestion)
  - [Silver Layer](#-silver-layer---cleaning--enrichment)
  - [Gold Layer](#-gold-layer---aggregations--business-logic)
- [Dashboard](#-dashboard)
- [How to Run](#-how-to-run)
- [Airflow DAG](#-airflow-dag)
- [Key Learnings](#-key-learnings)
- [Future Improvements](#-future-improvements)
- [Author](#-author)

---

## 📖 Project Overview

This project simulates a complete **data engineering pipeline** for an e-commerce platform. It covers every stage a data engineer owns in production:

- **Ingestion** — generating and loading raw data
- **Transformation** — cleaning, validating, and enriching data using PySpark
- **Orchestration** — scheduling and monitoring with Apache Airflow
- **Serving** — loading aggregated data into a PostgreSQL warehouse
- **Visualisation** — live KPI dashboard built with Streamlit

The pipeline follows the **Medallion Architecture** (Bronze → Silver → Gold), which is the industry standard pattern used by companies like Databricks, Netflix, and Uber.

---

## 🏗 Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                             │
│         Python Faker  ·  CSV Files  ·  Simulated Events         │
└─────────────────────────┬───────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                     BRONZE LAYER  🥉                            │
│              Raw Parquet files · No transformations             │
│         data/bronze/users · orders · products · events          │
└─────────────────────────┬───────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                     SILVER LAYER  🥈                            │
│         Cleaned · Deduplicated · Type-cast · Enriched           │
│    clean_orders · clean_products · clean_users · enrich.py      │
└─────────────────────────┬───────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                      GOLD LAYER  🥇                             │
│           Aggregated · Business-ready · Analytics               │
│      monthly_kpis · category_kpis · funnel · RFM segments       │
└─────────────────────────┬───────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                    SERVING LAYER  📊                            │
│          Streamlit Dashboard  ·  PostgreSQL Warehouse           │
└─────────────────────────────────────────────────────────────────┘
                          │
                 Orchestrated by
                          │
┌─────────────────────────────────────────────────────────────────┐
│                   APACHE AIRFLOW  ⚙️                            │
│         DAG: ecommerce_pipeline · Schedule: @daily              │
└─────────────────────────────────────────────────────────────────┘
```

---

## 🛠 Tech Stack

| Category | Technology | Purpose |
|---|---|---|
| Language | Python 3.12 | Core programming language |
| Processing | PySpark 3.5.1 | Distributed data transformation |
| Orchestration | Apache Airflow | Pipeline scheduling and monitoring |
| Storage | Parquet (PyArrow) | Columnar storage format |
| Warehouse | PostgreSQL | Final analytical warehouse |
| Dashboard | Streamlit + Plotly | Live KPI visualisation |
| Data Generation | Faker + Pandas | Realistic fake data simulation |
| Logging | Loguru | Structured pipeline logging |
| Testing | Pytest | Data quality validation |
| Environment | WSL2 + VSCode | Development environment |
| Version Control | Git + GitHub | Source control |

---

## 📁 Project Structure

```
ecommerce-pipeline/
│
├── config/
│   ├── config.yaml              # All settings — paths, DB, Spark config
│   └── schema.py                # Column schema definitions
│
├── data/
│   ├── bronze/                  # Raw parquet files (append only)
│   │   ├── users/
│   │   ├── products/
│   │   ├── orders/
│   │   └── events/
│   ├── silver/                  # Cleaned and enriched data
│   │   ├── users/
│   │   ├── products/
│   │   ├── orders/
│   │   └── enriched/
│   └── gold/                    # Aggregated business-ready data
│       ├── monthly_kpis/
│       ├── category_kpis/
│       ├── tier_kpis/
│       ├── funnel/
│       ├── rfm_scores/
│       └── segment_summary/
│
├── src/
│   ├── utils/
│   │   ├── spark_session.py     # SparkSession factory
│   │   ├── logger.py            # Loguru logger setup
│   │   └── file_utils.py        # Path helpers and config loader
│   │
│   ├── ingestion/
│   │   └── simulate_data.py     # Fake data generator (Faker)
│   │
│   ├── bronze/
│   │   └── ingest_to_bronze.py  # Add metadata columns
│   │
│   ├── silver/
│   │   ├── clean_orders.py      # Orders cleaning logic
│   │   ├── clean_products.py    # Products cleaning logic
│   │   ├── clean_users.py       # Users cleaning logic
│   │   └── enrich.py            # Join all tables + feature engineering
│   │
│   └── gold/
│       ├── kpi_aggregates.py    # Revenue, orders, profit KPIs
│       ├── funnel_analysis.py   # Purchase funnel + device breakdown
│       └── customer_segments.py # RFM scoring and segmentation
│
├── dags/
│   └── pipeline_dag.py          # Airflow DAG — full pipeline
│
├── dashboard/
│   └── app.py                   # Streamlit dashboard
│
├── notebooks/
│   └── explore_bronze.ipynb     # Data exploration notebooks
│
├── tests/
│   ├── test_bronze.py
│   ├── test_silver.py
│   └── test_gold.py
│
├── logs/
│   └── pipeline.log             # Auto-generated pipeline logs
│
├── .env                         # Secrets (gitignored)
├── .gitignore
├── requirements.txt
└── README.md
```

---

## 📊 Data Model

### Source Tables (Bronze)

#### `users` — 1,000 rows
| Column | Type | Description |
|---|---|---|
| user_id | string | Unique user identifier (USR00001) |
| name | string | Full name |
| email | string | Email address |
| city | string | City of residence |
| country | string | 2-letter country code |
| age | integer | User age (18–70) |
| tier | string | Loyalty tier (bronze/silver/gold/platinum) |
| joined_at | timestamp | Account creation date |
| is_active | boolean | Whether account is active |

#### `products` — 200 rows
| Column | Type | Description |
|---|---|---|
| product_id | string | Unique product identifier (PRD0001) |
| name | string | Product name |
| category | string | Category (Electronics, Clothing, etc.) |
| price | double | Selling price |
| cost | double | Cost price |
| stock | integer | Units in stock |
| rating | double | Average rating (1.0–5.0) |
| created_at | timestamp | Date product was listed |

#### `orders` — 5,000 rows
| Column | Type | Description |
|---|---|---|
| order_id | string | Unique order identifier (ORD000001) |
| user_id | string | Foreign key → users |
| product_id | string | Foreign key → products |
| quantity | integer | Units ordered |
| unit_price | double | Price at time of order |
| total_amount | double | quantity × unit_price |
| status | string | completed/shipped/cancelled/returned/pending |
| order_date | timestamp | When order was placed |
| shipped_date | timestamp | When order was shipped (nullable) |

#### `events` — 20,000 rows
| Column | Type | Description |
|---|---|---|
| event_id | string | Unique event identifier (EVT0000001) |
| user_id | string | Foreign key → users |
| product_id | string | Foreign key → products (nullable) |
| event_type | string | page_view/product_view/add_to_cart/checkout/purchase |
| session_id | string | UUID session identifier |
| device | string | mobile/desktop/tablet |
| timestamp | timestamp | When event occurred |

---

## 🔄 Pipeline Layers

### 🥉 Bronze Layer — Raw Ingestion

**File:** `src/bronze/ingest_to_bronze.py`

Reads raw Parquet files and adds 3 metadata columns to every table. No data transformations happen here — bronze is the **immutable raw copy** of all source data.

Metadata columns added:
| Column | Value | Purpose |
|---|---|---|
| load_date | today's date | When data was loaded |
| source | "simulate_data" | Where data came from |
| is_processed | False | Flag for downstream processing |

```
Raw CSV/Faker → Parquet → + metadata columns → data/bronze/
```

---

### 🥈 Silver Layer — Cleaning & Enrichment

**Files:** `src/silver/clean_orders.py`, `clean_products.py`, `clean_users.py`, `enrich.py`

This layer applies all data quality rules and joins tables together.

#### Cleaning Rules Applied

| Table | Rule | Reason |
|---|---|---|
| orders | Drop duplicate order_id | Prevents double counting revenue |
| orders | Drop null order_id/user_id/product_id | Orphan records unusable |
| orders | Filter total_amount > 0 | Negative orders = bad data |
| orders | Cast order_date to timestamp | Enable date calculations |
| orders | Add is_returned column | Easier downstream filtering |
| products | Filter price > cost | Impossible in real business |
| products | Fill missing ratings with avg | Preserve data instead of dropping |
| products | Standardise category to TitleCase | Prevent duplicate categories |
| products | Add profit_margin column | Key business metric |
| users | Validate email contains @ | Basic quality check |
| users | Uppercase country codes | Consistent grouping |
| users | Filter age 18–100 | Remove impossible values |
| users | Add age_group bucket column | Easier segmentation |

#### Enrichment (enrich.py)

Joins all 3 cleaned tables into one wide enriched table:

```
clean_orders
     + clean_products  (JOIN on product_id)
     + clean_users     (JOIN on user_id)
     + order_profit    (total_amount - cost × quantity)
     + order_year      (extracted from order_date)
     + order_month     (extracted from order_date)
     → data/silver/enriched/   (3,736 rows — completed + shipped only)
```

---

### 🥇 Gold Layer — Aggregations & Business Logic

**Files:** `src/gold/kpi_aggregates.py`, `funnel_analysis.py`, `customer_segments.py`

#### KPI Aggregates (kpi_aggregates.py)

Three aggregation tables saved to gold:

**monthly_kpis** — revenue trends over time
| Column | Description |
|---|---|
| order_year | Year |
| order_month | Month |
| total_revenue | Sum of all order amounts |
| total_orders | Count of orders |
| avg_order_value | Average order size |
| total_profit | Sum of order profits |
| unique_customers | Distinct buyers |

**category_kpis** — performance by product category
| Column | Description |
|---|---|
| category | Product category |
| total_revenue | Revenue from category |
| total_orders | Orders in category |
| avg_profit_margin | Average margin % |
| total_profit | Total profit |

**tier_kpis** — performance by customer loyalty tier
| Column | Description |
|---|---|
| tier | bronze/silver/gold/platinum |
| total_revenue | Revenue from tier |
| total_orders | Orders from tier |
| avg_order_value | Average spend |
| unique_customers | Customers in tier |

---

#### Funnel Analysis (funnel_analysis.py)

Tracks user drop-off across the purchase funnel:

```
page_view → product_view → add_to_cart → checkout → purchase
  100%  →      ~99%     →    ~98%      →   ~97%   →   ~95%
```

| Column | Description |
|---|---|
| funnel_step | Step name |
| unique_users | Users who reached this step |
| step_order | Sort order (1–5) |
| conversion_rate_pct | % of top-funnel users who reached this step |

Also produces a **device_breakdown** table showing mobile vs desktop vs tablet usage per event type.

---

#### Customer Segments — RFM Analysis (customer_segments.py)

Scores every customer on 3 dimensions:

| Metric | Meaning | Scoring |
|---|---|---|
| **R**ecency | Days since last order | Low days = score 3 (better) |
| **F**requency | Total number of orders | High orders = score 3 |
| **M**onetary | Total amount spent | High spend = score 3 |

RFM scores are combined (max 9) and customers are labelled:

| Segment | RFM Score | Description |
|---|---|---|
| Champion | 8–9 | Best customers — buy often, spend a lot, bought recently |
| Loyal | 6–7 | Regular customers with good spend |
| Potential | 5 | Showing promise — need nurturing |
| At Risk | 4 | Haven't bought recently — need re-engagement |
| Lost | 3 | Inactive low spenders |

---

## 📈 Dashboard

Built with **Streamlit + Plotly**. Reads directly from gold layer Parquet files.

**4 sections:**

1. **KPI Cards** — Total Revenue, Total Orders, Avg Order Value, Total Profit
2. **Charts Row 1** — Monthly Revenue trend line + Revenue by Category bar chart
3. **Charts Row 2** — Purchase Funnel chart + Revenue by Customer Tier donut
4. **Customer Segments** — RFM segment bar chart coloured by avg spend

---

## 🚀 How to Run

### Prerequisites
- WSL2 (Ubuntu)
- Python 3.10+
- Java 11 (OpenJDK)
- Git

### 1. Clone the repo
```bash
git clone git@github.com:deepsimrantechie/E-commerce-ETL.git
cd E-commerce-ETL
```

### 2. Create virtual environment
```bash
python3 -m venv venv
source venv/bin/activate
```

### 3. Install dependencies
```bash
pip install -r requirements.txt
```

### 4. Set Java home
```bash
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
```

### 5. Run the full pipeline
```bash
# Step 1 — generate data
python3 -m src.ingestion.simulate_data

# Step 2 — bronze layer
python3 -m src.bronze.ingest_to_bronze

# Step 3 — silver layer
python3 -m src.silver.clean_orders
python3 -m src.silver.clean_products
python3 -m src.silver.clean_users
python3 -m src.silver.enrich

# Step 4 — gold layer
python3 -m src.gold.kpi_aggregates
python3 -m src.gold.funnel_analysis
python3 -m src.gold.customer_segments

# Step 5 — dashboard
streamlit run dashboard/app.py
```

### 6. Run with Airflow
```bash
export AIRFLOW_HOME=/path/to/project/airflow
airflow standalone
# Open http://localhost:8080
```

---

## ⚙️ Airflow DAG

**DAG ID:** `ecommerce_pipeline`
**Schedule:** `@daily`
**Tasks:** 9

```
simulate_data
      ↓
ingest_to_bronze
      ↓
 ┌────┴────┬────────┐
clean_   clean_   clean_
orders  products  users
 └────┬────┴────────┘
      ↓
   enrich
      ↓
 ┌────┴──────────┬──────────────┐
kpi_         funnel_       customer_
aggregates   analysis      segments
```

Tasks at the same level run **in parallel** to save time.

---

## 💡 Key Learnings

- Medallion architecture separates concerns cleanly — raw, clean, and aggregated data never mix
- Reading and writing to the same Parquet path in Spark causes file-not-found errors — always use separate input/output paths
- PySpark local mode needs `spark.sql.shuffle.partitions=4` for performance on small datasets
- Airflow DAG import errors silently prevent dags from appearing in the UI — always run `airflow dags list-import-errors`
- Column name conflicts during joins must be resolved with `.alias()` before joining, not after

---

## 🔮 Future Improvements

- [ ] Add Delta Lake for ACID transactions and time travel
- [ ] Replace local Parquet with cloud storage (S3 / GCS)
- [ ] Add Great Expectations for data quality validation
- [ ] Add PostgreSQL star schema warehouse loading
- [ ] Containerise with Docker Compose
- [ ] Add CI/CD with GitHub Actions
- [ ] Stream real-time events with Kafka

---

## 👤 Author

**Simran**
Final year student | Aspiring Data Engineer

[![GitHub](https://img.shields.io/badge/GitHub-deepsimrantechie-black?logo=github)](https://github.com/deepsimrantechie)

---

> ⭐ If you found this project useful, please give it a star — it helps others find it!
