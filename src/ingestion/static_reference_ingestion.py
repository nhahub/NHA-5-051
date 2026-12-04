import logging

from datetime import datetime, timezone

import requests

from src.database.raw_static_postgres_loader import (
    create_db_connection,
    load_static_snapshot
)


# ==========================================
# Configuration
# ==========================================

BASE_URL = "https://tie.digitraffic.fi"

TIMEOUT = 60

logger = logging.getLogger(__name__)


# ==========================================
# Static Endpoint Configurations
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
# Data Fetching
# ==========================================

def fetch_data(endpoint, params=None):

    url = f"{BASE_URL}{endpoint}"

    logger.info(
        "Fetching Static data | Endpoint: %s",
        endpoint
    )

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
# Message Key Extraction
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
        return str(index)

    return str(key)


# ==========================================
# API Response Processing
# ==========================================

def prepare_datasets(data, config):

    # Direct list response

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

    if not isinstance(data, dict):
        raise ValueError(
            "API response must be a dictionary or list."
        )

    # Multiple datasets from one endpoint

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

            records_key = dataset_config["records_key"]

            if records_key not in data:
                raise ValueError(
                    f"Missing response field: {records_key}"
                )

            records = data[records_key]

            if not isinstance(records, list):
                raise ValueError(
                    f"Expected a list for {records_key}"
                )

            datasets.append({
                "topic": dataset_config["topic"],
                "records": records,
                "key_field": dataset_config["key_field"]
            })

        return metadata, datasets

    # Single dataset response

    records_key = config["records_key"]

    if records_key not in data:
        raise ValueError(
            f"Missing response field: {records_key}"
        )

    records = data[records_key]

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
# Static Record Preparation
# ==========================================

def prepare_static_records(records, key_field):

    prepared_records = []

    for index, record in enumerate(records):

        message_key = extract_record_key(
            record,
            key_field,
            index
        )

        prepared_records.append({
            "record_index": index,
            "message_key": message_key,
            "data": record
        })

    return prepared_records


# ==========================================
# Single Endpoint Ingestion
# ==========================================

def ingest_endpoint(endpoint):

    config = ENDPOINT_CONFIGS.get(endpoint)

    if config is None:
        raise ValueError(
            f"Unknown Static endpoint: {endpoint}"
        )

    # Fetch API response

    data = fetch_data(
        endpoint,
        params=config.get("params")
    )

    fetched_at = datetime.now(timezone.utc)

    # Prepare datasets

    metadata, datasets = prepare_datasets(
        data,
        config
    )

    logger.info(
        "Prepared %s dataset(s) | Endpoint: %s",
        len(datasets),
        endpoint
    )

    results = []

    # Connect to PostgreSQL

    connection = create_db_connection()

    try:

        for dataset in datasets:

            topic = dataset["topic"]

            records = prepare_static_records(
                dataset["records"],
                dataset["key_field"]
            )

            result = load_static_snapshot(
                connection=connection,
                topic=topic,
                source_endpoint=endpoint,
                records=records,
                source_metadata=metadata,
                fetched_at=fetched_at
            )

            results.append(result)

            logger.info(
                "Endpoint dataset loaded | "
                "Endpoint: %s | Topic: %s | Records: %s",
                endpoint,
                topic,
                result["loaded_count"]
            )

    finally:

        connection.close()

    return results