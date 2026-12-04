
import json
import logging

from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata

from src.config.settings import KAFKA_BOOTSTRAP_SERVERS

from src.database.raw_dynamic_postgres_loader import (
    create_db_connection,
    insert_dynamic_messages
)


# ==========================================
# Configuration
# ==========================================

KAFKA_SERVER = KAFKA_BOOTSTRAP_SERVERS

GROUP_ID = "digitraffic-raw-loader-v1"

BATCH_SIZE = 500


# ==========================================
# Dynamic Topics Only
# ==========================================

TOPICS = [
    "tms.stations.data.raw",
    "maintenance.routes.latest.raw",
    "traffic.announcements.raw",
    "traffic.roadworks.raw",
    "traffic.datex2.raw",
    "variable.signs.raw",
    "weather.forecasts.raw",
    "weather.stations.data.raw"
]


# ==========================================
# Logging
# ==========================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


# ==========================================
# Kafka Consumer
# ==========================================

def create_consumer():

    return KafkaConsumer(
        bootstrap_servers=KAFKA_SERVER,
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        key_deserializer=lambda key:
            key.decode("utf-8") if key else None,
        value_deserializer=lambda value:
            json.loads(value.decode("utf-8")),
        max_poll_records=BATCH_SIZE
    )


# ==========================================
# Main
# ==========================================

def main():

    connection = None
    kafka_consumer = None

    try:

        # Connect to PostgreSQL
        logger.info("Connecting to PostgreSQL...")

        connection = create_db_connection()

        logger.info("PostgreSQL connected successfully.")

        # Connect to Kafka
        logger.info("Connecting to Kafka...")

        kafka_consumer = create_consumer()

        kafka_consumer.subscribe(TOPICS)

        logger.info("Dynamic Raw Consumer started.")
        logger.info(
            "Subscribed to %s Dynamic topics.",
            len(TOPICS)
        )

        # Processing Loop
        while True:

            records = kafka_consumer.poll(
                timeout_ms=1000,
                max_records=BATCH_SIZE
            )

            messages = [
                message
                for partition_messages in records.values()
                for message in partition_messages
            ]

            if not messages:
                continue

            # Load Dynamic messages into PostgreSQL
            attempted = insert_dynamic_messages(
                connection,
                messages
            )

            # Commit Kafka offsets only after successful DB commit
            offsets = {}

            for message in messages:

                topic_partition = (
                    message.topic,
                    message.partition
                )

                offsets.setdefault(
                    topic_partition,
                    message.offset + 1
                )

                offsets[topic_partition] = max(
                    offsets[topic_partition],
                    message.offset + 1
                )

            commit_offsets = {
                TopicPartition(topic, partition):
                    OffsetAndMetadata(offset, "")
                for (topic, partition), offset in offsets.items()
            }

            kafka_consumer.commit(
                offsets=commit_offsets
            )

            logger.info(
                "Successfully processed Dynamic batch | Messages: %s",
                attempted
            )

    except KeyboardInterrupt:

        logger.info("Dynamic Raw Consumer stopped by user.")

    except Exception:

        logger.exception(
            "Dynamic Raw Consumer failed. "
            "Uncommitted messages will be reprocessed."
        )

        raise

    finally:

        if kafka_consumer is not None:
            kafka_consumer.close()

        if connection is not None:
            connection.close()

        logger.info("Connections closed.")


if __name__ == "__main__":
    main()
