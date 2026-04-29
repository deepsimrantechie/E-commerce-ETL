import pandas as pd
import numpy as np
from faker import Faker
import random
import os
import sys
from datetime import datetime, timedelta

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from src.utils.logger import get_logger
from src.utils.file_utils import load_config, ensure_dir, bronze_path

logger = get_logger("simulate_data")
fake = Faker()

def load_cfg():
    cfg = load_config()
    gen = cfg["data_generation"]
    Faker.seed(gen["seed"])
    random.seed(gen["seed"])
    np.random.seed(gen["seed"])
    return gen

def generate_users(n):
    logger.info(f"Generating {n} users...")
    tiers = ["bronze", "silver", "gold", "platinum"]
    records = []
    for i in range(1, n + 1):
        joined = fake.date_time_between(start_date="-3y", end_date="now")
        records.append({
            "user_id":   f"USR{i:05d}",
            "name":      fake.name(),
            "email":     fake.unique.email(),
            "city":      fake.city(),
            "country":   fake.country_code(),
            "age":       random.randint(18, 70),
            "tier":      random.choices(tiers, weights=[50, 30, 15, 5])[0],
            "joined_at": joined.isoformat(),
            "is_active": random.choices([True, False], weights=[85, 15])[0],
        })
    return pd.DataFrame(records)

def generate_products(n):
    logger.info(f"Generating {n} products...")
    categories = ["Electronics", "Clothing", "Books", "Home", "Sports", "Beauty", "Food"]
    records = []
    for i in range(1, n + 1):
        records.append({
            "product_id": f"PRD{i:04d}",
            "name":       fake.catch_phrase(),
            "category":   random.choice(categories),
            "price":      round(random.uniform(5.0, 999.0), 2),
            "cost":       round(random.uniform(2.0, 400.0), 2),
            "stock":      random.randint(0, 500),
            "rating":     round(random.uniform(1.0, 5.0), 1),
            "created_at": fake.date_time_between(start_date="-4y", end_date="-1y").isoformat(),
        })
    return pd.DataFrame(records)

def generate_orders(n, user_ids, product_ids):
    logger.info(f"Generating {n} orders...")
    statuses = ["completed", "shipped", "cancelled", "returned", "pending"]
    records = []
    for i in range(1, n + 1):
        order_date = fake.date_time_between(start_date="-2y", end_date="now")
        qty = random.randint(1, 5)
        price = round(random.uniform(5.0, 999.0), 2)
        records.append({
            "order_id":     f"ORD{i:06d}",
            "user_id":      random.choice(user_ids),
            "product_id":   random.choice(product_ids),
            "quantity":     qty,
            "unit_price":   price,
            "total_amount": round(qty * price, 2),
            "status":       random.choices(statuses, weights=[55, 20, 10, 8, 7])[0],
            "order_date":   order_date.isoformat(),
            "shipped_date": (order_date + timedelta(days=random.randint(1, 5))).isoformat()
                            if random.random() > 0.2 else None,
        })
    return pd.DataFrame(records)

def generate_events(n, user_ids, product_ids):
    logger.info(f"Generating {n} events...")
    event_types = ["page_view", "product_view", "add_to_cart", "checkout", "purchase"]
    records = []
    for i in range(1, n + 1):
        records.append({
            "event_id":   f"EVT{i:07d}",
            "user_id":    random.choice(user_ids),
            "product_id": random.choice(product_ids + [None] * 20),
            "event_type": random.choices(event_types, weights=[40, 25, 20, 10, 5])[0],
            "session_id": fake.uuid4(),
            "device":     random.choice(["mobile", "desktop", "tablet"]),
            "timestamp":  fake.date_time_between(start_date="-2y", end_date="now").isoformat(),
        })
    return pd.DataFrame(records)

def save_to_bronze(df, entity):
    path = bronze_path(entity)
    ensure_dir(path)
    file_path = os.path.join(path, f"{entity}_raw.parquet")
    df.to_parquet(file_path, index=False)
    logger.info(f"Saved {len(df)} rows to {file_path}")

def run():
    cfg = load_cfg()

    users    = generate_users(cfg["n_users"])
    products = generate_products(cfg["n_products"])
    orders   = generate_orders(cfg["n_orders"], users["user_id"].tolist(), products["product_id"].tolist())
    events   = generate_events(cfg["n_events"], users["user_id"].tolist(), products["product_id"].tolist())

    save_to_bronze(users,    "users")
    save_to_bronze(products, "products")
    save_to_bronze(orders,   "orders")
    save_to_bronze(events,   "events")

    print("\n✅ Bronze layer populated!")
    print(f"   users    → {len(users):,} rows")
    print(f"   products → {len(products):,} rows")
    print(f"   orders   → {len(orders):,} rows")
    print(f"   events   → {len(events):,} rows")

if __name__ == "__main__":
    run()