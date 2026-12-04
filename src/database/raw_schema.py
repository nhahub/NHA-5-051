
import logging


RAW_MESSAGES_TABLE_SQL = """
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
)
"""


RAW_MESSAGES_INDEXES = [
    """
    CREATE INDEX IF NOT EXISTS idx_kafka_messages_endpoint
    ON raw.kafka_messages (source_endpoint)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_kafka_messages_fetched_at
    ON raw.kafka_messages (fetched_at)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_kafka_messages_topic
    ON raw.kafka_messages (topic)
    """
]


def ensure_raw_messages_table(connection):
    """Ensure the shared Raw messages table exists."""

    with connection.cursor() as cursor:
        cursor.execute("CREATE SCHEMA IF NOT EXISTS raw")

        cursor.execute(RAW_MESSAGES_TABLE_SQL)

        for statement in RAW_MESSAGES_INDEXES:
            cursor.execute(statement)

    logging.info("Raw messages table is ready.")
