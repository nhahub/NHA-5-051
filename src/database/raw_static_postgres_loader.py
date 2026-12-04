
import hashlib
import logging
import uuid

from datetime import datetime, timezone

import psycopg
from psycopg.types.json import Jsonb

from src.config.settings import DB_CONFIG, validate_db_config
from src.database.raw_schema import ensure_raw_messages_table


logger = logging.getLogger(__name__)


# ==========================================
# Static Topics
# ==========================================

STATIC_TOPICS = {
    "tms.stations.reference.raw",
    "tms.sensors.reference.raw",
    "maintenance.tasks.reference.raw",
    "traffic.area_geometries.reference.raw",
    "traffic.locations.reference.raw",
    "traffic.location_subtypes.reference.raw",
    "traffic.location_types.reference.raw",
    "weather.stations.reference.raw",
    "weather.sensors.reference.raw",
    "variable.signs.code_descriptions.reference.raw",
    "weather.forecast_sections.raw",
}


# ==========================================
# Snapshot Tables
# ==========================================

CREATE_STAGING_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS raw.static_snapshot_staging (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    snapshot_id UUID NOT NULL,
    topic TEXT NOT NULL,
    message_key TEXT,
    source_endpoint TEXT NOT NULL,
    fetched_at TIMESTAMPTZ,
    record_index INTEGER,
    source_metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    data JSONB NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    kafka_timestamp TIMESTAMPTZ,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT unique_staging_kafka_message
        UNIQUE (topic, kafka_partition, kafka_offset)
)
"""


CREATE_SNAPSHOT_RUNS_SQL = """
CREATE TABLE IF NOT EXISTS raw.static_snapshot_runs (
    topic TEXT NOT NULL,
    snapshot_id UUID NOT NULL,
    source_endpoint TEXT NOT NULL,
    expected_count BIGINT NOT NULL CHECK (expected_count >= 0),
    status TEXT NOT NULL DEFAULT 'loading'
        CHECK (status IN ('loading', 'completed')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,
    PRIMARY KEY (topic, snapshot_id)
)
"""


CREATE_STAGING_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_static_staging_snapshot
ON raw.static_snapshot_staging (topic, snapshot_id)
"""


def ensure_static_snapshot_tables(connection):
    """Create the Static snapshot support tables."""

    with connection.cursor() as cursor:
        cursor.execute("CREATE SCHEMA IF NOT EXISTS raw")
        cursor.execute(CREATE_STAGING_TABLE_SQL)
        cursor.execute(CREATE_SNAPSHOT_RUNS_SQL)
        cursor.execute(CREATE_STAGING_INDEX_SQL)


# ==========================================
# Database Connection
# ==========================================

def create_db_connection():

    validate_db_config()

    connection = psycopg.connect(**DB_CONFIG)

    try:
        ensure_raw_messages_table(connection)
        ensure_static_snapshot_tables(connection)
        connection.commit()

        logger.info(
            "Static PostgreSQL connection established."
        )

        return connection

    except Exception:
        connection.rollback()
        connection.close()
        raise


# ==========================================
# Timestamp Handling
# ==========================================

def parse_timestamp(value):

    if value is None:
        return datetime.now(timezone.utc)

    if isinstance(value, datetime):
        timestamp = value
    else:
        timestamp = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    return timestamp.astimezone(timezone.utc)


# ==========================================
# Synthetic Database Identity
# ==========================================

def generate_synthetic_offset(snapshot_id, record_index):
    """
    Generate a deterministic BIGINT for a Static record.

    Kafka partition -1 is reserved for direct Static ingestion.
    The generated offset distinguishes records and snapshots.
    """

    identity = f"{snapshot_id}:{record_index}".encode("utf-8")

    digest = hashlib.sha256(identity).digest()

    return int.from_bytes(digest[:8], "big") & 0x7FFFFFFFFFFFFFFF


# ==========================================
# Validation
# ==========================================

def validate_static_records(records):

    if not isinstance(records, list):
        raise ValueError("Static records must be a list.")

    validated_indices = set()

    for item in records:

        if not isinstance(item, dict):
            raise ValueError(
                "Each prepared Static record must be a dictionary."
            )

        record_index = item.get("record_index")

        if not isinstance(record_index, int) or record_index < 0:
            raise ValueError("Invalid Static record_index.")

        if record_index in validated_indices:
            raise ValueError(
                f"Duplicate record_index: {record_index}"
            )

        validated_indices.add(record_index)

        if "data" not in item:
            raise ValueError(
                f"Missing data in record index {record_index}"
            )

    return records


# ==========================================
# SQL Statements
# ==========================================

INSERT_SNAPSHOT_RUN_SQL = """
INSERT INTO raw.static_snapshot_runs (
    topic,
    snapshot_id,
    source_endpoint,
    expected_count
)
VALUES (%s, %s, %s, %s)
"""


INSERT_STAGING_SQL = """
INSERT INTO raw.static_snapshot_staging (
    snapshot_id,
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
    %s, %s, %s, %s, %s, %s,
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
# Snapshot Loading
# ==========================================

def load_static_snapshot(
    connection,
    topic,
    source_endpoint,
    records,
    source_metadata,
    fetched_at
):
    """
    Load one complete Static dataset directly into PostgreSQL.

    Uses the existing staging and atomic replacement design.
    No Kafka Producer or Consumer is required.
    """

    if topic not in STATIC_TOPICS:
        raise ValueError(
            f"Unsupported Static topic: {topic}"
        )

    if not source_endpoint:
        raise ValueError("source_endpoint is required.")

    if not isinstance(source_metadata, dict):
        raise ValueError("source_metadata must be a dictionary.")

    records = validate_static_records(records)

    snapshot_id = uuid.uuid4()
    expected_count = len(records)

    fetched_at = parse_timestamp(fetched_at)

    staging_rows = []

    for item in records:

        record_index = item["record_index"]

        message_key = item.get("message_key")

        if message_key is not None:
            message_key = str(message_key)

        staging_rows.append((
            snapshot_id,
            topic,
            message_key,
            source_endpoint,
            fetched_at,
            record_index,
            Jsonb(source_metadata),
            Jsonb(item["data"]),
            -1,
            generate_synthetic_offset(snapshot_id, record_index),
            None
        ))

    try:

        # Serialize replacement operations for the same Topic.
        with connection.transaction():

            with connection.cursor() as cursor:

                cursor.execute(
                    """
                    SELECT pg_advisory_xact_lock(
                        hashtextextended(%s, 0)
                    )
                    """,
                    (topic,)
                )

                # Register the Snapshot.
                cursor.execute(
                    INSERT_SNAPSHOT_RUN_SQL,
                    (
                        topic,
                        snapshot_id,
                        source_endpoint,
                        expected_count
                    )
                )

                # Stage all records.
                if staging_rows:
                    cursor.executemany(
                        INSERT_STAGING_SQL,
                        staging_rows
                    )

                # Verify the staged record count.
                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM raw.static_snapshot_staging
                    WHERE topic = %s
                      AND snapshot_id = %s
                    """,
                    (topic, snapshot_id)
                )

                actual_count = cursor.fetchone()[0]

                if actual_count != expected_count:
                    raise RuntimeError(
                        f"Snapshot count mismatch | "
                        f"Topic: {topic} | "
                        f"Expected: {expected_count} | "
                        f"Received: {actual_count}"
                    )

                # Atomic replacement of the existing Topic data.
                cursor.execute(
                    """
                    DELETE FROM raw.kafka_messages
                    WHERE topic = %s
                    """,
                    (topic,)
                )

                cursor.execute(
                    """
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
                    SELECT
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
                    FROM raw.static_snapshot_staging
                    WHERE topic = %s
                      AND snapshot_id = %s
                    """,
                    (topic, snapshot_id)
                )

                # Mark the Snapshot as completed.
                cursor.execute(
                    """
                    UPDATE raw.static_snapshot_runs
                    SET status = 'completed',
                        completed_at = CURRENT_TIMESTAMP
                    WHERE topic = %s
                      AND snapshot_id = %s
                    """,
                    (topic, snapshot_id)
                )

                # Remove temporary staged records.
                cursor.execute(
                    """
                    DELETE FROM raw.static_snapshot_staging
                    WHERE topic = %s
                      AND snapshot_id = %s
                    """,
                    (topic, snapshot_id)
                )

        logger.info(
            "Static snapshot loaded successfully | "
            "Topic: %s | Records: %s | Snapshot ID: %s",
            topic,
            expected_count,
            snapshot_id
        )

        return {
            "topic": topic,
            "snapshot_id": str(snapshot_id),
            "expected_count": expected_count,
            "loaded_count": expected_count,
            "status": "completed"
        }

    except Exception:

        logger.exception(
            "Static snapshot loading failed | Topic: %s",
            topic
        )

        raise
