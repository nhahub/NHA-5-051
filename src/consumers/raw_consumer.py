
import json
import logging

from kafka import (
    KafkaConsumer,
    KafkaAdminClient,
    TopicPartition
)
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

DELETE_TIMEOUT_MS = 30000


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
# Kafka Admin Client
# ==========================================

def create_admin_client():

    return KafkaAdminClient(
        bootstrap_servers=KAFKA_SERVER,
        client_id="digitraffic-raw-cleaner"
    )


# ==========================================
# Kafka Records Deletion
# ==========================================


def delete_records_up_to_offsets(
    admin_client,
    offsets,
    reason
):
    """
    Delete Kafka records with offsets smaller than
    the supplied offsets.

    Offsets must already be committed in PostgreSQL
    and Kafka.
    """

    records_to_delete = {
        topic_partition: offset
        for topic_partition, offset in offsets.items()
        if offset is not None and offset > 0
    }

    if not records_to_delete:
        return

    results = admin_client.delete_records(
        records_to_delete,
        timeout_ms=DELETE_TIMEOUT_MS
    )

    for topic_partition, requested_offset in records_to_delete.items():

        result = results.get(topic_partition)

        if result is None:
            raise RuntimeError(
                f"Missing DeleteRecords response for {topic_partition}"
            )

        error_code = result.get("error_code")

        if error_code != 0:
            raise RuntimeError(
                f"Kafka DeleteRecords failed | "
                f"Topic: {topic_partition.topic} | "
                f"Partition: {topic_partition.partition} | "
                f"Error code: {error_code}"
            )

        low_watermark = result.get("low_watermark")

        if low_watermark is None:
            raise RuntimeError(
                f"Missing low_watermark for {topic_partition}"
            )

        if low_watermark < requested_offset:
            raise RuntimeError(
                f"Kafka deletion incomplete | "
                f"Topic: {topic_partition.topic} | "
                f"Requested: {requested_offset} | "
                f"Actual: {low_watermark}"
            )

        logger.info(
            "Kafka records cleanup successful | "
            "Reason: %s | Topic: %s | Partition: %s | "
            "Requested offset: %s | Low watermark: %s",
            reason,
            topic_partition.topic,
            topic_partition.partition,
            requested_offset,
            low_watermark
        )


# ==========================================
# Startup Recovery
# ==========================================

def cleanup_previously_committed_records(admin_client):
    """
    Recover deletions that may have been interrupted
    after Kafka offset commit.

    Kafka group offsets are safe deletion boundaries
    because the application commits them only after
    PostgreSQL transaction commit.
    """

    logger.info(
        "Checking previously committed Kafka offsets..."
    )

    group_offsets = admin_client.list_group_offsets(
        GROUP_ID
    ).get(GROUP_ID, {})

    safe_offsets = {
        topic_partition: metadata.offset
        for topic_partition, metadata in group_offsets.items()
        if topic_partition.topic in TOPICS
        and metadata.offset is not None
        and metadata.offset > 0
    }

    if not safe_offsets:

        logger.info(
            "No previously committed records require cleanup."
        )

        return

    delete_records_up_to_offsets(
        admin_client,
        safe_offsets,
        reason="startup recovery"
    )

    logger.info(
        "Startup Kafka cleanup completed."
    )


# ==========================================
# Main
# ==========================================

def main():

    connection = None
    kafka_consumer = None
    admin_client = None

    try:

        # --------------------------------------
        # PostgreSQL Connection
        # --------------------------------------

        logger.info(
            "Connecting to PostgreSQL..."
        )

        connection = create_db_connection()

        logger.info(
            "PostgreSQL connected successfully."
        )

        # --------------------------------------
        # Kafka Admin Connection
        # --------------------------------------

        logger.info(
            "Connecting to Kafka Admin Client..."
        )

        admin_client = create_admin_client()

        logger.info(
            "Kafka Admin Client connected."
        )

        # --------------------------------------
        # Startup Recovery
        # --------------------------------------

        cleanup_previously_committed_records(
            admin_client
        )

        # --------------------------------------
        # Kafka Consumer Connection
        # --------------------------------------

        logger.info(
            "Connecting to Kafka Consumer..."
        )

        kafka_consumer = create_consumer()

        kafka_consumer.subscribe(TOPICS)

        logger.info(
            "Dynamic Raw Consumer started."
        )

        logger.info(
            "Subscribed to %s Dynamic topics.",
            len(TOPICS)
        )

        # --------------------------------------
        # Processing Loop
        # --------------------------------------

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

            # ----------------------------------
            # Step 1: PostgreSQL Commit
            # ----------------------------------

            attempted = insert_dynamic_messages(
                connection,
                messages
            )

            # ----------------------------------
            # Step 2: Build Kafka Offsets
            # ----------------------------------

            offsets = {}

            for message in messages:

                topic_partition = TopicPartition(
                    message.topic,
                    message.partition
                )

                next_offset = message.offset + 1

                offsets[topic_partition] = max(
                    offsets.get(topic_partition, 0),
                    next_offset
                )

            commit_offsets = {
                topic_partition: OffsetAndMetadata(
                    offset,
                    ""
                )
                for topic_partition, offset in offsets.items()
            }

            # ----------------------------------
            # Step 3: Kafka Offset Commit
            # ----------------------------------

            kafka_consumer.commit(
                offsets=commit_offsets
            )

            # ----------------------------------
            # Step 4: Delete Processed Records
            # ----------------------------------

            delete_records_up_to_offsets(
                admin_client,
                offsets,
                reason="batch cleanup"
            )

            logger.info(
                "Successfully processed Dynamic batch | "
                "Messages: %s | Partitions: %s",
                attempted,
                len(offsets)
            )

    except KeyboardInterrupt:

        logger.info(
            "Dynamic Raw Consumer stopped by user."
        )

    except Exception:

        logger.exception(
            "Dynamic Raw Consumer failed. "
            "Uncommitted records will be reprocessed. "
            "Previously committed records will be checked "
            "during startup recovery."
        )

        raise

    finally:

        if kafka_consumer is not None:
            kafka_consumer.close()

        if admin_client is not None:
            admin_client.close()

        if connection is not None:
            connection.close()

        logger.info(
            "Connections closed."
        )


if __name__ == "__main__":
    main()
