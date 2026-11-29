import json
from pathlib import Path
from datetime import datetime, timezone
import time
import requests
from kafka import KafkaProducer

from src.config.settings import KAFKA_BOOTSTRAP_SERVERS
import xmltodict
from src.utils.kafka_serializers import (
    StringKeySerializer,
    JsonValueSerializer
)
# ==============================
# Configuration
# ==============================

BASE_URL = "https://tie.digitraffic.fi"

KAFKA_SERVER = KAFKA_BOOTSTRAP_SERVERS

TIMEOUT = 60

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SCHEDULE_PATH = (
    PROJECT_ROOT / "src" / "config" / "fetch_schedule.json"
)


ENDPOINT_CONFIGS = [
    {
    "endpoint": "/api/tms/v1/stations/data",
    "topic": "tms.stations.data.raw",
    "record_type": "list",
    "key_field": "tmsNumber"
},

    {
    "endpoint": "/api/maintenance/v1/tracking/routes/latest",
    "topic": "maintenance.routes.latest.raw",
    "record_type": "geojson",
    "subtype": "state-roads",
    "params": {
        "domain": "state-roads"
    },
    "key_field": "properties.id"
},
{
    "endpoint": "/api/traffic-message/v2/traffic-announcements",
    "topic": "traffic.announcements.raw",
    "record_type": "geojson",
    "key_field": "properties.situationId"
},
{
    "endpoint": "/api/traffic-message/v2/roadworks",
    "topic": "traffic.roadworks.raw",
    "record_type": "geojson",
    "key_field": "properties.situationId"
},
{
    "endpoint": "/api/variable-sign/v1/signs",
    "topic": "variable.signs.raw",
    "record_type": "geojson",
    "key_field": "properties.id"
},
{
    "endpoint": "/api/traffic-message/v2/traffic-data/datex2-3.7.xml",
    "topic": "traffic.datex2.raw",
    "record_type": "datex2",
    "key_field": "data.@id"
},
{
    "endpoint": "/api/weather/v1/forecast-sections/forecasts",
    "topic": "weather.forecasts.raw",
    "record_type": "weather_forecasts",
    "key_field": "kafka_key"
},
{
    "endpoint": "/api/weather/v1/stations/data",
    "topic": "weather.stations.data.raw",
    "record_type": "weather_stations_data",
    "key_field": "id"
}
]

# ==============================
# Schedule
# ==============================

def load_fetch_schedule():

    with open(SCHEDULE_PATH, "r", encoding="utf-8") as file:
        schedule = json.load(file)

    return {
        (item["api"], item.get("subtype")): item
        for item in schedule
    }


# ==============================
# Data Fetching
# ==============================

def fetch_data(endpoint, params=None):
    """
    Fetch data from a specific Digitraffic endpoint.
    Supports both JSON and XML responses.
    """

    url = f"{BASE_URL}{endpoint}"

    print(f"Fetching data from: {endpoint}")

    response = requests.get(
        url,
        params=params,
        timeout=TIMEOUT
    )

    response.raise_for_status()

    # Handle XML response
    if endpoint.endswith(".xml"):
        return xmltodict.parse(response.content)

    # Handle JSON response
    return response.json()

# ==============================
# Extract individual records based on response structure
# ==============================

def extract_records(data, record_type):
    """
    Extract individual records based on response structure.
    """

    # TMS endpoint
    if record_type == "list":

        records = data.get("stations", [])

        metadata = {
            "data_updated_time": data.get("dataUpdatedTime")
        }

        return records, metadata

    # GeoJSON FeatureCollection
    elif record_type == "geojson":

        records = data.get("features", [])

        metadata = {
            "collection_type": data.get("type"),
            "collection_updated_at": data.get("dataUpdatedTime")
        }

        return records, metadata

    # DATEX II XML
    elif record_type == "datex2":

        payload = data.get("d2:payload", {})

        situations = payload.get("sit:situation") or []

        # Normalize single situation into a list
        if isinstance(situations, dict):
            situations = [situations]

        records = []

        for situation in situations:

            situation_id = situation.get("@id")

            situation_records = situation.get("sit:situationRecord") or []

            # Normalize single record into a list
            if isinstance(situation_records, dict):
                situation_records = [situation_records]

            for record in situation_records:

                records.append({
                    "situation_id": situation_id,
                    "data": record
                })

        metadata = {
            "publication_time": payload.get("com:publicationTime"),
            "publication_creator": payload.get("com:publicationCreator"),
            "language": payload.get("@lang"),
            "model_base_version": payload.get("@modelBaseVersion")
        }

        return records, metadata
    # Weather Forecast Sections
    elif record_type == "weather_forecasts":

        sections = data.get("forecastSections", [])

        records = []

        for section in sections:

            section_id = section.get("id")

            section_updated_time = section.get(
            "dataUpdatedTime"
        ) or data.get("dataUpdatedTime")

            forecasts = section.get("forecasts", [])

            for forecast in forecasts:

                forecast_time = forecast.get("time")

                records.append({
                "kafka_key": f"{section_id}_{forecast_time}",

                "forecast_section_id": section_id,

                "section_updated_time": section_updated_time,

                "forecast": forecast
            })

        metadata = {
        "data_updated_time": data.get("dataUpdatedTime"),
        "total_sections": len(sections),
        "total_forecasts": len(records)
    }

        return records, metadata

    # Weather Stations Data
    elif record_type == "weather_stations_data":

        stations = data.get("stations", [])

        metadata = {
        "data_updated_time": data.get("dataUpdatedTime"),
        "total_stations": len(stations)
    }

        return stations, metadata

    raise ValueError(f"Unsupported record type: {record_type}")


# ==============================
# Extract Kafka Message Key
# ==============================


def get_record_key(record, key_field, index):

    if not key_field:
        return str(index)

    value = record

    for key in key_field.split("."):
        if not isinstance(value, dict):
            raise ValueError(
                f"Cannot extract Kafka key: '{key_field}' "
                f"at record index {index}"
            )

        value = value.get(key)

    if value is None:
        raise ValueError(
            f"Missing Kafka key '{key_field}' "
            f"at record index {index}"
        )

    return str(value)

# ==============================
# Kafka Producer
# ==============================

def create_producer():

    return KafkaProducer(

        bootstrap_servers=KAFKA_SERVER,

        value_serializer=JsonValueSerializer(),

        key_serializer=StringKeySerializer(),

        acks="all",
        retries=5
    )


# ==============================
# Main
# ==============================



def main():

    schedule = load_fetch_schedule()
    producer = create_producer()

    # Track the next execution time of each endpoint
    next_run = {
        (config["endpoint"], config.get("subtype")): 0
        for config in ENDPOINT_CONFIGS
    }

    try:
        while True:

            for config in ENDPOINT_CONFIGS:

                current_time = time.monotonic()

                endpoint = config["endpoint"]
                topic = config["topic"]
                record_type = config["record_type"]
                subtype = config.get("subtype")

                schedule_key = (endpoint, subtype)
                schedule_item = schedule.get(schedule_key)

                if schedule_item is None:
                    raise ValueError(
                        f"Endpoint not found in fetch schedule: {endpoint}"
                    )

                interval_seconds = schedule_item["interval_seconds"]

                # Skip endpoint if its next execution time has not arrived
                if current_time < next_run[schedule_key]:
                    continue

                # Record execution start time
                execution_started_at = current_time

                try:

                    # Fetch API data
                    data = fetch_data(
                        endpoint,
                        params=config.get("params")
                    )

                    # Extract records and metadata
                    records, source_metadata = extract_records(
                        data,
                        record_type
                    )

                    fetched_at = datetime.now(
                        timezone.utc
                    ).isoformat()

                    print(
                        f"Fetched {len(records)} records "
                        f"from {endpoint}"
                    )

                    # Send records to Kafka
                    sent_count = 0

                    for index, record in enumerate(records):

                        record_key = get_record_key(
                            record,
                            config.get("key_field"),
                            index
                        )

                        message = {
                            "source_endpoint": endpoint,
                            "fetched_at": fetched_at,
                            "record_index": index,
                            "source_metadata": source_metadata,
                            "data": record
                        }

                        future = producer.send(
                            topic,
                            key=str(record_key),
                            value=message
                        )

                        future.get(timeout=60)

                        sent_count += 1

                    producer.flush()

                    print(
                        f"Successfully delivered {sent_count}/{len(records)} "
                        f"records to topic: {topic}"
                    )

                except Exception as error:

                    print(
                        f"Error processing endpoint {endpoint}: {error}"
                    )

                finally:

                    # Schedule the next execution
                    next_execution = (
                        execution_started_at + interval_seconds
                    )

                    current_time = time.monotonic()

                    # Skip missed execution intervals
                    while next_execution <= current_time:
                        next_execution += interval_seconds

                    next_run[schedule_key] = next_execution

            # Update overdue endpoint schedules
            current_time = time.monotonic()

            for config in ENDPOINT_CONFIGS:

                endpoint = config["endpoint"]
                subtype = config.get("subtype")
                schedule_key = (endpoint, subtype)

                interval_seconds = schedule[schedule_key]["interval_seconds"]

                if next_run[schedule_key] <= current_time:

                    missed_intervals = (
                        int(
                        (current_time - next_run[schedule_key])
                        // interval_seconds
                         ) + 1
                    )

                    next_run[schedule_key] += (
                     missed_intervals * interval_seconds
                        )


# Calculate time until the next endpoint execution
            wait_time = max(
                 0,
                 min(next_run.values()) - time.monotonic()
            )

            print(f"Next fetch in {wait_time:.1f} seconds")

            time.sleep(wait_time)

    except KeyboardInterrupt:
        print("\nDynamic Producer stopped.")

    finally:
        producer.close()


if __name__ == "__main__":
    main()