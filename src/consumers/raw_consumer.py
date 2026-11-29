import json
import logging
from pyexpat.errors import messages
from kafka import KafkaConsumer, TopicPartition, consumer
from kafka.structs import OffsetAndMetadata
from src.config.settings import KAFKA_BOOTSTRAP_SERVERS

from src.database.raw_postgres_loader import (
    create_db_connection,
    insert_messages
)


# ==========================================
# Configuration
# ==========================================

KAFKA_SERVER = KAFKA_BOOTSTRAP_SERVERS

GROUP_ID = "digitraffic-raw-loader-v1"

BATCH_SIZE = 500

TOPICS = [

    # ==================================
    # Static Reference Data
    # ==================================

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


    # ==================================
    # Dynamic Data
    # ==================================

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
    consumer = None

    try:

        # Connect to PostgreSQL
        logging.info("Connecting to PostgreSQL...")

        connection = create_db_connection()

        logging.info("PostgreSQL connected successfully")

        # Connect to Kafka
        logging.info("Connecting to Kafka...")

        consumer = create_consumer()

        consumer.subscribe(TOPICS)

        logging.info("Raw Consumer started")
        logging.info("Subscribed to %s topics", len(TOPICS))

        # Processing Loop
        while True:

            records = consumer.poll(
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

            # Save messages to Raw Database
            attempted = insert_messages(
                connection,
                messages
            )

            # Commit Kafka offsets after successful DB transaction
            offsets = {}

            for message in messages:

                topic_partition = message.topic, message.partition

                offsets.setdefault(
                topic_partition,
                message.offset + 1
                )

                offsets[topic_partition] = max(
                offsets[topic_partition],
                message.offset + 1
                )

            commit_offsets = {
                TopicPartition(topic, partition): OffsetAndMetadata(offset, "")
                for (topic, partition), offset in offsets.items()
            }

            consumer.commit(offsets=commit_offsets)

            logging.info(
                "Successfully processed batch | Messages: %s",
                attempted
            )

    except KeyboardInterrupt:

        logging.info("Raw Consumer stopped by user")

    except Exception:

        logging.exception(
            "Raw Consumer failed. "
            "Uncommitted messages will be reprocessed."
        )

        raise

    finally:

        if consumer is not None:
            consumer.close()

        if connection is not None:
            connection.close()

        logging.info("Connections closed")


if __name__ == "__main__":
    main()