import logging

from datetime import datetime, timezone

import psycopg
from psycopg.types.json import Jsonb

from src.config.settings import DB_CONFIG, validate_db_config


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


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


INSERT_RAW_SQL = """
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
    DO NOTHING;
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
    DO NOTHING;
"""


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

def create_raw_tables(connection):

    ddl_statements = [

        # Create Raw schema
        """
        CREATE SCHEMA IF NOT EXISTS raw;
        """,

        # Main Kafka messages table
        """
        CREATE TABLE IF NOT EXISTS raw.kafka_messages (
            id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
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
            CONSTRAINT unique_kafka_message
                UNIQUE (topic, kafka_partition, kafka_offset)
        );
        """,

        # Static snapshot staging table
        """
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
        );
        """,

        # Snapshot tracking table
        """
        CREATE TABLE IF NOT EXISTS raw.static_snapshot_runs (
            topic TEXT NOT NULL,
            snapshot_id UUID NOT NULL,
            source_endpoint TEXT NOT NULL,
            expected_count BIGINT NOT NULL
                CHECK (expected_count >= 0),
            status TEXT NOT NULL DEFAULT 'loading'
                CHECK (status IN ('loading', 'completed')),
            started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            completed_at TIMESTAMPTZ,
            PRIMARY KEY (topic, snapshot_id)
        );
        """,

        # Indexes
        """
        CREATE INDEX IF NOT EXISTS idx_kafka_messages_endpoint
        ON raw.kafka_messages (source_endpoint);
        """,

        """
        CREATE INDEX IF NOT EXISTS idx_kafka_messages_fetched_at
        ON raw.kafka_messages (fetched_at);
        """,

        """
        CREATE INDEX IF NOT EXISTS idx_kafka_messages_topic
        ON raw.kafka_messages (topic);
        """,

        """
        CREATE INDEX IF NOT EXISTS idx_static_staging_snapshot
        ON raw.static_snapshot_staging (topic, snapshot_id);
        """
    ]

    with connection.cursor() as cursor:
        for statement in ddl_statements:
            cursor.execute(statement)

    logging.info("Raw schema and tables are ready.")



def create_db_connection():

    validate_db_config()

    connection = psycopg.connect(**DB_CONFIG)

    try:
        create_raw_tables(connection)
        connection.commit()

        logging.info(
            "Connected to PostgreSQL. Raw tables are ready."
        )

        return connection

    except Exception:
        connection.rollback()
        connection.close()
        raise

def prepare_message(message):

    payload = message.value

    if not isinstance(payload, dict):
        raise ValueError(
            f"Invalid Kafka payload in topic: {message.topic}"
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


def prepare_staging_message(message):

    payload = message.value

    snapshot_id = payload.get("snapshot_id")

    if not snapshot_id:
        raise ValueError(
            f"Missing snapshot_id in topic: {message.topic}"
        )

    row = prepare_message(message)

    return (
        snapshot_id,
        *row
    )


def register_snapshot(connection, message):

    payload = message.value

    snapshot_id = payload.get("snapshot_id")
    source_endpoint = payload.get("source_endpoint")

    data = payload.get("data", {})

    topic = data.get("topic")
    expected_count = data.get("expected_count")

    if not all([
        snapshot_id,
        source_endpoint,
        topic
    ]):
        raise ValueError("Invalid snapshot completion message.")

    if topic != message.topic:
        raise ValueError(
            "Completion topic does not match Kafka message topic."
        )

    if not isinstance(expected_count, int) or expected_count < 0:
        raise ValueError("Invalid expected_count.")

    with connection.cursor() as cursor:

        cursor.execute(
            """
            INSERT INTO raw.static_snapshot_runs (
                topic,
                snapshot_id,
                source_endpoint,
                expected_count
            )
            VALUES (%s, %s, %s, %s)

            ON CONFLICT (topic, snapshot_id)
            DO UPDATE SET
                expected_count = EXCLUDED.expected_count
            WHERE
                raw.static_snapshot_runs.status = 'loading'
                AND raw.static_snapshot_runs.expected_count =
                    EXCLUDED.expected_count;
            """,
            (
                topic,
                snapshot_id,
                source_endpoint,
                expected_count
            )
        )


def finalize_snapshot(connection, topic, snapshot_id):

    with connection.cursor() as cursor:

        cursor.execute(
            """
            SELECT expected_count, status
            FROM raw.static_snapshot_runs
            WHERE topic = %s
              AND snapshot_id = %s
            FOR UPDATE;
            """,
            (topic, snapshot_id)
        )

        run = cursor.fetchone()

        if run is None:
            return False

        expected_count, status = run

        if status == "completed":
            return True

        cursor.execute(
            """
            SELECT COUNT(*)
            FROM raw.static_snapshot_staging
            WHERE topic = %s
              AND snapshot_id = %s;
            """,
            (topic, snapshot_id)
        )

        actual_count = cursor.fetchone()[0]

        if actual_count < expected_count:
            logging.info(
                "Snapshot waiting for records | Topic: %s | "
                "Expected: %s | Received: %s",
                topic,
                expected_count,
                actual_count
            )
            return False

        if actual_count > expected_count:
            raise ValueError(
                f"Snapshot has more records than expected: {topic}"
            )

        # Atomic replacement starts here.

        cursor.execute(
            """
            DELETE FROM raw.kafka_messages
            WHERE topic = %s;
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
              AND snapshot_id = %s;
            """,
            (topic, snapshot_id)
        )

        cursor.execute(
            """
            UPDATE raw.static_snapshot_runs
            SET status = 'completed',
                completed_at = CURRENT_TIMESTAMP
            WHERE topic = %s
              AND snapshot_id = %s;
            """,
            (topic, snapshot_id)
        )

        cursor.execute(
            """
            DELETE FROM raw.static_snapshot_staging
            WHERE topic = %s
              AND snapshot_id = %s;
            """,
            (topic, snapshot_id)
        )

        logging.info(
            "Snapshot replaced successfully | Topic: %s | Records: %s",
            topic,
            actual_count
        )

        return True


def insert_messages(connection, messages):

    if not messages:
        return 0

    touched_snapshots = set()

    try:

        with connection.cursor() as cursor:

            for message in messages:

                topic = message.topic
                payload = message.value

                if topic not in STATIC_TOPICS:

                    row = prepare_message(message)

                    cursor.execute(
                        INSERT_RAW_SQL,
                        row
                    )

                    continue

                message_type = payload.get(
                    "message_type",
                    "data"
                )

                if message_type == "data":

                    row = prepare_staging_message(message)

                    cursor.execute(
                            INSERT_STAGING_SQL,
                                row
                            )
                    touched_snapshots.add(
                        (topic, row[0])
                    )

                elif message_type == "snapshot_complete":

                    register_snapshot(
                        connection,
                        message
                    )

                    touched_snapshots.add(
                        (topic, payload["snapshot_id"])
                    )

                else:

                    raise ValueError(
                        f"Unknown message_type: {message_type}"
                    )

        for topic, snapshot_id in touched_snapshots:

            finalize_snapshot(
                connection,
                topic,
                snapshot_id
            )

        connection.commit()

        return len(messages)

    except Exception:

        connection.rollback()

        raise