import os
import yaml

def load_config():
    with open("config/config.yaml", "r") as f:
        return yaml.safe_load(f)

def ensure_dir(path):
    os.makedirs(path, exist_ok=True)

def bronze_path(entity):
    config = load_config()
    return os.path.join(config["paths"]["raw_data"], entity)

def silver_path(entity):
    config = load_config()
    return os.path.join(config["paths"]["silver_data"], entity)

def gold_path(entity):
    config = load_config()
    return os.path.join(config["paths"]["gold_data"], entity)