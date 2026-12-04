
import logging

from datetime import datetime, timezone

import psycopg
from psycopg.types.json import Jsonb

from src.config.settings import DB_CONFIG, validate_db_config
from src.database.raw_schema import ensure_raw_messages_table


# ==========================================
# Dynamic Kafka Topics
# ==========================================

DYNAMIC_TOPICS = {
    "tms.stations.data.raw",
    "maintenance.routes.latest.raw",
    "traffic.announcements.raw",
    "traffic.roadworks.raw",
    "traffic.datex2.raw",
    "variable.signs.raw",
    "weather.forecasts.raw",
    "weather.stations.data.raw",
}


# ==========================================
# Logging
# ==========================================

logger = logging.getLogger(__name__)


# ==========================================
# SQL
# ==========================================

INSERT_DYNAMIC_SQL = """
    INSERT INTO raw.kafka_messages (
        topic,
        message_key,
        source_endpoint,
        fetched_at,
        record_index,
        source_metadata,
        data,
        kafka_partition,
        kafka_offset,
        kafka_timestamp
    )
    VALUES (
        %s, %s, %s, %s, %s,
        %s, %s, %s, %s, %s
    )
    ON CONFLICT (
        topic,
        kafka_partition,
        kafka_offset
    )
    DO NOTHING
"""


# ==========================================
# Timestamp Handling
# ==========================================

def parse_timestamp(value):

    if not value:
        return None

    if isinstance(value, datetime):
        timestamp = value
    else:
        timestamp = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    return timestamp.astimezone(timezone.utc)


def get_kafka_timestamp(timestamp):

    if timestamp is None or timestamp < 0:
        return None

    return datetime.fromtimestamp(
        timestamp / 1000,
        tz=timezone.utc
    )


# ==========================================
# Database Connection
# ==========================================

def create_db_connection():

    validate_db_config()

    connection = psycopg.connect(**DB_CONFIG)

    try:
        ensure_raw_messages_table(connection)
        connection.commit()

        logger.info(
            "Dynamic PostgreSQL connection established."
        )

        return connection

    except Exception:
        connection.rollback()
        connection.close()
        raise


# ==========================================
# Message Preparation
# ==========================================

def prepare_dynamic_message(message):

    payload = message.value

    if not isinstance(payload, dict):
        raise ValueError(
            f"Invalid payload in topic: {message.topic}"
        )

    if message.topic not in DYNAMIC_TOPICS:
        raise ValueError(
            f"Unsupported Dynamic topic: {message.topic}"
        )

    source_endpoint = payload.get("source_endpoint")

    if not source_endpoint:
        raise ValueError(
            f"Missing source_endpoint in topic: {message.topic}"
        )

    if "data" not in payload:
        raise ValueError(
            f"Missing data field in topic: {message.topic}"
        )

    source_metadata = payload.get("source_metadata") or {}

    if not isinstance(source_metadata, dict):
        raise ValueError(
            f"Invalid source_metadata in topic: {message.topic}"
        )

    return (
        message.topic,
        message.key,
        source_endpoint,
        parse_timestamp(payload.get("fetched_at")),
        payload.get("record_index"),
        Jsonb(source_metadata),
        Jsonb(payload["data"]),
        message.partition,
        message.offset,
        get_kafka_timestamp(message.timestamp)
    )


# ==========================================
# Dynamic Message Insertion
# ==========================================

def insert_dynamic_messages(connection, messages):

    if not messages:
        return 0

    try:
        with connection.cursor() as cursor:

            for message in messages:

                row = prepare_dynamic_message(message)

                cursor.execute(
                    INSERT_DYNAMIC_SQL,
                    row
                )

        connection.commit()

        logger.info(
            "Dynamic batch processed successfully | Messages: %s",
            len(messages)
        )

        return len(messages)

    except Exception:
        connection.rollback()

        logger.exception(
            "Dynamic batch insertion failed."
        )

        raise
