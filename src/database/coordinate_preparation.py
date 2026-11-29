import logging

import psycopg

from src.config.settings import DB_CONFIG, validate_db_config
from src.utils.coordinate_converter import convert_finland_coordinates


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


SOURCE_QUERY = """
    SELECT
        record_id,
        version,
        raw_message_id,
        point_easting,
        point_northing
    FROM silver.datex2_record_locations;
"""


UPSERT_QUERY = """
    INSERT INTO prepared.datex2_location_coordinates (
        record_id,
        version,
        raw_message_id,
        longitude,
        latitude,
        coordinate_system,
        transformed_at
    )
    VALUES (
        %s, %s, %s, %s, %s, 'EPSG:4326',
        CURRENT_TIMESTAMP
    )
    ON CONFLICT (record_id, version)
    DO UPDATE SET
        raw_message_id = EXCLUDED.raw_message_id,
        longitude = EXCLUDED.longitude,
        latitude = EXCLUDED.latitude,
        coordinate_system = EXCLUDED.coordinate_system,
        transformed_at = CURRENT_TIMESTAMP;
"""


def prepare_coordinates(connection):
    with connection.cursor() as cursor:
        cursor.execute(SOURCE_QUERY)
        source_records = cursor.fetchall()

    prepared_records = []

    for record in source_records:
        (
            record_id,
            version,
            raw_message_id,
            easting,
            northing
        ) = record

        longitude, latitude = convert_finland_coordinates(
            easting,
            northing
        )

        prepared_records.append((
            record_id,
            version,
            raw_message_id,
            longitude,
            latitude
        ))

    if prepared_records:
        with connection.cursor() as cursor:
            cursor.executemany(
                UPSERT_QUERY,
                prepared_records
            )

        connection.commit()

    converted_count = sum(
        1
        for record in prepared_records
        if record[3] is not None and record[4] is not None
    )

    logging.info(
        "Coordinate preparation completed | "
        "Total: %s | Converted: %s | Without coordinates: %s",
        len(prepared_records),
        converted_count,
        len(prepared_records) - converted_count
    )


def main():
    validate_db_config()

    with psycopg.connect(**DB_CONFIG) as connection:
        prepare_coordinates(connection)


if __name__ == "__main__":
    main()