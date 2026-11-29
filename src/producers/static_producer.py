import json
import uuid
import time
import logging
from pathlib import Path
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

from src.config.settings import KAFKA_BOOTSTRAP_SERVERS
from src.utils.kafka_serializers import (
    StringKeySerializer,
    JsonValueSerializer
)

# ==========================================
# Configuration
# ==========================================

BASE_URL = "https://tie.digitraffic.fi"
KAFKA_SERVER = KAFKA_BOOTSTRAP_SERVERS
TIMEOUT = 60
RETRY_INTERVAL = 60

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SCHEDULE_PATH = (
    PROJECT_ROOT / "src" / "config" / "fetch_schedule.json"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)

logger = logging.getLogger(__name__)


# ==========================================
# Endpoint Configurations
# ==========================================

ENDPOINT_CONFIGS = {

    "/api/tms/v1/stations": {
        "topic": "tms.stations.reference.raw",
        "records_key": "features",
        "key_field": "properties.tmsNumber"
    },

    "/api/tms/v1/sensors": {
        "topic": "tms.sensors.reference.raw",
        "records_key": "sensors",
        "key_field": "id"
    },

    "/api/maintenance/v1/tracking/tasks": {
        "topic": "maintenance.tasks.reference.raw",
        "key_field": "id"
    },

    "/api/traffic-message/v2/area-geometries": {
        "topic": "traffic.area_geometries.reference.raw",
        "records_key": "features",
        "key_field": "properties.locationCode",
        "params": {
            "lastUpdated": "false",
            "includeGeometry": "true"
        }
    },

    "/api/traffic-message/v2/locations": {
        "topic": "traffic.locations.reference.raw",
        "records_key": "features",
        "key_field": "properties.locationCode"
    },

    "/api/traffic-message/v2/locations/types": {
        "datasets": [
            {
                "topic": "traffic.location_subtypes.reference.raw",
                "records_key": "locationSubtypes",
                "key_field": "subtypeCode"
            },
            {
                "topic": "traffic.location_types.reference.raw",
                "records_key": "locationTypes",
                "key_field": "typeCode"
            }
        ]
    },

    "/api/weather/v1/stations": {
        "topic": "weather.stations.reference.raw",
        "records_key": "features",
        "key_field": "properties.id"
    },

    "/api/weather/v1/sensors": {
        "topic": "weather.sensors.reference.raw",
        "records_key": "sensors",
        "key_field": "id"
    },

    "/api/variable-sign/v1/signs/code-descriptions": {
        "topic": "variable.signs.code_descriptions.reference.raw",
        "records_key": "signTypes",
        "key_field": "code"
    },

    "/api/weather/v2/forecast-sections": {
        "topic": "weather.forecast_sections.raw",
        "records_key": "features",
        "key_field": "properties.id"
    }
}


# ==========================================
# Schedule
# ==========================================

def load_fetch_schedule():

    if not SCHEDULE_PATH.exists():
        raise FileNotFoundError(
            f"Fetch schedule not found: {SCHEDULE_PATH}"
        )

    with open(SCHEDULE_PATH, "r", encoding="utf-8") as file:
        schedule = json.load(file)

    if not isinstance(schedule, list):
        raise ValueError(
            "Fetch schedule must contain a JSON list."
        )

    return {
        (item["api"], item.get("subtype")): item
        for item in schedule
    }


# ==========================================
# Data Fetching
# ==========================================

def fetch_data(endpoint, params=None):

    url = f"{BASE_URL}{endpoint}"

    logger.info("Fetching static data | Endpoint: %s", endpoint)

    response = requests.get(
        url,
        params=params,
        timeout=TIMEOUT
    )

    response.raise_for_status()

    data = response.json()

    if not isinstance(data, (dict, list)):
        raise ValueError(
            f"Unexpected API response format: {endpoint}"
        )

    logger.info(
        "API response received successfully | Endpoint: %s",
        endpoint
    )

    return data


# ==========================================
# Kafka Producer
# ==========================================

def create_producer():

    return KafkaProducer(

        bootstrap_servers=KAFKA_SERVER,

        value_serializer=JsonValueSerializer(),

        key_serializer=StringKeySerializer(),

        acks="all",
        retries=5
    )


# ==========================================
# Message Preparation
# ==========================================

def prepare_message(endpoint, record, index, metadata, snapshot_id):

    return {
        "message_type": "data",
        "snapshot_id": snapshot_id,
        "source_endpoint": endpoint,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "record_index": index,
        "source_metadata": metadata,
        "data": record
    }


# ==========================================
# Completion Message Preparation
# ==========================================

def prepare_completion_message(
    endpoint,
    topic,
    snapshot_id,
    expected_count,
    metadata
):

    return {
        "message_type": "snapshot_complete",
        "snapshot_id": snapshot_id,
        "source_endpoint": endpoint,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "record_index": None,
        "source_metadata": metadata,
        "data": {
            "topic": topic,
            "expected_count": expected_count
        }
    }


# ==========================================
# Kafka Key Extraction
# ==========================================

def extract_record_key(record, key_field, index):

    key = record

    for field in key_field.split("."):

        if isinstance(key, dict):
            key = key.get(field)

        else:
            key = None
            break

    if key is None:
        return index

    return key


# ==========================================
# API Response Processing
# ==========================================

def prepare_datasets(data, config):

    # --------------------------------------
    # API returns a list directly
    # --------------------------------------

    if isinstance(data, list):

        if "topic" not in config:
            raise ValueError(
                "Endpoint configuration is missing topic."
            )

        return {}, [
            {
                "topic": config["topic"],
                "records": data,
                "key_field": config["key_field"]
            }
        ]

    # --------------------------------------
    # API returns a dictionary
    # --------------------------------------

    if "datasets" in config:

        datasets = []

        records_keys = [
            dataset["records_key"]
            for dataset in config["datasets"]
        ]

        metadata = {
            key: value
            for key, value in data.items()
            if key not in records_keys
        }

        for dataset_config in config["datasets"]:

            records = data.get(
                dataset_config["records_key"], []
            )

            if not isinstance(records, list):
                raise ValueError(
                    f"Expected a list for "
                    f"{dataset_config['records_key']}"
                )

            datasets.append({
                "topic": dataset_config["topic"],
                "records": records,
                "key_field": dataset_config["key_field"]
            })

        return metadata, datasets

    # --------------------------------------
    # Single dataset
    # --------------------------------------

    records_key = config["records_key"]

    records = data.get(records_key, [])

    if not isinstance(records, list):
        raise ValueError(
            f"Expected a list for {records_key}"
        )

    metadata = {
        key: value
        for key, value in data.items()
        if key != records_key
    }

    datasets = [
        {
            "topic": config["topic"],
            "records": records,
            "key_field": config["key_field"]
        }
    ]

    return metadata, datasets


# ==========================================
# Endpoint Processing
# ==========================================

def process_endpoint(producer, endpoint, config):

    data = fetch_data(
        endpoint,
        params=config.get("params")
    )

    metadata, datasets = prepare_datasets(
        data,
        config
    )

    # Process each dataset independently

    for dataset in datasets:

        topic = dataset["topic"]
        records = dataset["records"]
        key_field = dataset["key_field"]

        snapshot_id = str(uuid.uuid4())

        expected_count = len(records)

        logger.info(
            "Starting snapshot | Topic: %s | Snapshot ID: %s | Expected: %s",
            topic,
            snapshot_id,
            expected_count
        )

        delivery_futures = []

        # ----------------------------------
        # Send data records
        # ----------------------------------

        for index, record in enumerate(records):

            message = prepare_message(
                endpoint,
                record,
                index,
                metadata,
                snapshot_id
            )

            key = extract_record_key(
                record,
                key_field,
                index
            )

            future = producer.send(
                topic,
                key=str(key),
                value=message
            )

            delivery_futures.append(future)

        # ----------------------------------
        # Confirm data message delivery
        # ----------------------------------

        producer.flush()

        for future in delivery_futures:
            future.get(timeout=TIMEOUT)

        sent_count = len(delivery_futures)

        if sent_count != expected_count:
            raise RuntimeError(
                f"Snapshot count mismatch | "
                f"Topic: {topic} | "
                f"Expected: {expected_count} | "
                f"Sent: {sent_count}"
            )

        logger.info(
            "All data messages acknowledged | Topic: %s | Records: %s",
            topic,
            sent_count
        )

        # ----------------------------------
        # Send snapshot completion marker
        # ----------------------------------

        completion_message = prepare_completion_message(
            endpoint,
            topic,
            snapshot_id,
            expected_count,
            metadata
        )

        completion_future = producer.send(
            topic,
            key=f"__SNAPSHOT_COMPLETE__:{snapshot_id}",
            value=completion_message
        )

        producer.flush()

        # Confirm completion marker delivery

        completion_future.get(timeout=TIMEOUT)

        logger.info(
            "Snapshot completed successfully | "
            "Topic: %s | Records: %s | Snapshot ID: %s",
            topic,
            sent_count,
            snapshot_id
        )


# ==========================================
# Main
# ==========================================

def main():

    schedule = load_fetch_schedule()

    next_fetch = {}

    # --------------------------------------
    # Validate endpoint schedules
    # --------------------------------------

    for endpoint in ENDPOINT_CONFIGS:

        schedule_item = schedule.get((endpoint, None))

        if schedule_item is None:
            raise ValueError(
                f"No schedule found for endpoint: {endpoint}"
            )

        interval = schedule_item.get("interval_seconds")

        if not isinstance(interval, (int, float)) or interval <= 0:
            raise ValueError(
                f"Invalid fetch interval for endpoint: {endpoint}"
            )

        next_fetch[endpoint] = {
            "interval": interval,
            "time": 0
        }

    producer = create_producer()

    logger.info("Static Producer started successfully.")

    try:

        while True:

            current_time = time.time()

            for endpoint, config in ENDPOINT_CONFIGS.items():

                if current_time >= next_fetch[endpoint]["time"]:

                    try:

                        process_endpoint(
                            producer,
                            endpoint,
                            config
                        )

                        next_fetch[endpoint]["time"] = (
                            time.time()
                            + next_fetch[endpoint]["interval"]
                        )

                    except (requests.RequestException, ValueError) as error:

                        logger.exception(
                            "API or response error | Endpoint: %s | Error: %s",
                            endpoint,
                            error
                        )

                        next_fetch[endpoint]["time"] = (
                            time.time() + RETRY_INTERVAL
                        )

            # ----------------------------------
            # Calculate next check time
            # ----------------------------------

            wait_times = [
                item["time"] - time.time()
                for item in next_fetch.values()
            ]

            sleep_time = max(1, min(wait_times))

            logger.info(
                "Next check in %s seconds",
                int(sleep_time)
            )

            time.sleep(sleep_time)

    except KeyboardInterrupt:

        logger.info("Static Producer stopped by user.")

    finally:

        logger.info("Closing Kafka Producer...")

        producer.close()

        logger.info("Kafka Producer closed successfully.")


# ==========================================
# Entry Point
# ==========================================

if __name__ == "__main__":
    main()