from loguru import logger
import os

os.makedirs("logs", exist_ok=True)

logger.add(
    "logs/pipeline.log",
    format="{time:YYYY-MM-DD HH:mm:ss} | {level} | {name} | {message}",
    rotation="10 MB",
    retention="7 days",
    level="INFO"
)

def get_logger(name: str):
    return logger.bind(name=name)

# import loguru import logger
# import os 

# os.makedirs("logs",exist_ok=True)

# logger.add(
#     "logs/pipeline.log",
#     format="{time:YYYY-MM-DD HH:mm:ss} / {level} / {name} / {message}}",
#     rotation ="10 MB",
#     retention = "7 days",
#     level = "INFO"
# )