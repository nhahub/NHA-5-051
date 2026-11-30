import os
from pathlib import Path

from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(PROJECT_ROOT / ".env")


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:29092"
)


DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "traffic_analytics"),
    "user": os.getenv("DB_USER", "de_user"),
    "password": os.getenv("DB_PASSWORD"),
}


def validate_db_config():
    if not DB_CONFIG["password"]:
        raise RuntimeError(
            "DB_PASSWORD environment variable is not set."
        )
