
import logging
import os
import subprocess

from datetime import timedelta

import pendulum

from airflow.sdk import DAG, task

from src.ingestion.static_reference_ingestion import (
    ingest_endpoint,
    ENDPOINT_CONFIGS
)


logger = logging.getLogger(__name__)


# ==========================================
# DBT Configuration
# ==========================================

DBT_EXECUTABLE = "/home/airflow/.local/bin/dbt"

DBT_PROJECT_DIR = "/opt/airflow/dbt_project"

DBT_PROFILES_DIR = "/home/airflow/.dbt"


# ==========================================
# Endpoint Schedules
# ==========================================

HOURLY_ENDPOINTS = [
    "/api/tms/v1/stations",
    "/api/tms/v1/sensors",
    "/api/weather/v1/stations",
    "/api/weather/v1/sensors",
]


DAILY_ENDPOINTS = [
    "/api/maintenance/v1/tracking/tasks",
    "/api/traffic-message/v2/area-geometries",
    "/api/traffic-message/v2/locations",
    "/api/traffic-message/v2/locations/types",
    "/api/variable-sign/v1/signs/code-descriptions",
    "/api/weather/v2/forecast-sections",
]


# ==========================================
# DBT Model Selection
# ==========================================

# Hourly Silver Models
HOURLY_SILVER_MODELS = [
    "tms_stations",
    "tms_sensors",
    "weather_stations",
    "weather_sensors",
]


# Hourly Gold Models + Required Seeds
HOURLY_GOLD_MODELS = [
    "tms_sensor_translations",
    "weather_sensors_translation",

    "dim_station",
    "dim_tms_sensor",
    "dim_weather_station",
    "dim_weather_sensor",
]


# Daily Silver Models
DAILY_SILVER_MODELS = [
    "maintenance_tasks",
    "traffic_area_geometries",
    "traffic_locations",
    "traffic_location_subtypes",
    "traffic_location_types",
    "variable_sign_codes",
    "weather_forecast_sections",
]


# Daily Gold Models
DAILY_GOLD_MODELS = [
    "dim_area",
    "dim_location",
    "dim_maintenance_task",
    "dim_variable_sign_code",
    "dim_weather_forecast_section",
]


# ==========================================
# Configuration Validation
# ==========================================

SCHEDULED_ENDPOINTS = set(
    HOURLY_ENDPOINTS + DAILY_ENDPOINTS
)

if SCHEDULED_ENDPOINTS != set(ENDPOINT_CONFIGS):
    raise ValueError(
        "Scheduled endpoints do not match ENDPOINT_CONFIGS."
    )

if len(SCHEDULED_ENDPOINTS) != (
    len(HOURLY_ENDPOINTS) + len(DAILY_ENDPOINTS)
):
    raise ValueError(
        "An endpoint is assigned to more than one schedule."
    )


# ==========================================
# Static Ingestion Task
# ==========================================

@task(
    retries=2,
    retry_delay=timedelta(minutes=5)
)
def run_static_ingestion(endpoint: str):

    logger.info(
        "Starting Static ingestion | Endpoint: %s",
        endpoint
    )

    ingest_endpoint(endpoint)

    logger.info(
        "Static ingestion completed successfully | Endpoint: %s",
        endpoint
    )


# ==========================================
# DBT Build Task
# ==========================================

@task(
    retries=1,
    retry_delay=timedelta(minutes=5),
    pool="dbt_postgres_pool"
)
def run_dbt_build(
    layer: str,
    models: list,
    run_label: str
):

    logger.info(
        "Starting DBT %s build | Models: %s",
        layer,
        models
    )

    target_path = f"/tmp/dbt_target_{run_label}"
    log_path = f"/tmp/dbt_logs_{run_label}"

    os.makedirs(target_path, exist_ok=True)
    os.makedirs(log_path, exist_ok=True)

    command = [
        DBT_EXECUTABLE,
        "build",

        "--project-dir",
        DBT_PROJECT_DIR,

        "--profiles-dir",
        DBT_PROFILES_DIR,

        "--select",
        *models,

        "--target-path",
        target_path,

        "--log-path",
        log_path,

        "--no-partial-parse",
    ]

    logger.info(
        "Executing DBT command: %s",
        command
    )

    subprocess.run(
        command,
        cwd=DBT_PROJECT_DIR,
        check=True,
        text=True,
    )

    logger.info(
        "DBT %s build completed successfully.",
        layer
    )


# ==========================================
# Hourly DAG
# ==========================================

with DAG(
    dag_id="static_reference_hourly",
    description="Hourly Static Ingestion + Silver + Gold",
    schedule="0 * * * *",

    start_date=pendulum.datetime(
        2026, 12, 3, tz="Africa/Cairo"
    ),

    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,

    default_args={
        "owner": "traffic-analytics",
    },

    tags=["static", "reference", "hourly", "dbt"],

) as hourly_dag:

    # Task 1: Ingestion

    ingestion_tasks = []

    for endpoint in HOURLY_ENDPOINTS:

        task_id = (
            "ingest_"
            + endpoint.strip("/")
                .replace("/", "_")
                .replace("-", "_")
                .replace(".", "_")
        )

        ingestion_task = run_static_ingestion.override(
            task_id=task_id
        )(endpoint)

        ingestion_tasks.append(ingestion_task)


    # Task 2: Silver

    silver_task = run_dbt_build.override(
        task_id="build_hourly_silver"
    )(
        layer="Silver",
        models=HOURLY_SILVER_MODELS,
        run_label="hourly_silver"
    )


    # Task 3: Gold

    gold_task = run_dbt_build.override(
        task_id="build_hourly_gold"
    )(
        layer="Gold",
        models=HOURLY_GOLD_MODELS,
        run_label="hourly_gold"
    )


    # Dependencies

    for ingestion_task in ingestion_tasks:
        ingestion_task >> silver_task

    silver_task >> gold_task


# ==========================================
# Daily DAG
# ==========================================

with DAG(
    dag_id="static_reference_daily",
    description="Daily Static Ingestion + Silver + Gold",
    schedule="0 2 * * *",

    start_date=pendulum.datetime(
        2026, 12, 3, tz="Africa/Cairo"
    ),

    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,

    default_args={
        "owner": "traffic-analytics",
    },

    tags=["static", "reference", "daily", "dbt"],

) as daily_dag:

    # Task 1: Ingestion

    ingestion_tasks = []

    for endpoint in DAILY_ENDPOINTS:

        task_id = (
            "ingest_"
            + endpoint.strip("/")
                .replace("/", "_")
                .replace("-", "_")
                .replace(".", "_")
        )

        ingestion_task = run_static_ingestion.override(
            task_id=task_id
        )(endpoint)

        ingestion_tasks.append(ingestion_task)


    # Task 2: Silver

    silver_task = run_dbt_build.override(
        task_id="build_daily_silver"
    )(
        layer="Silver",
        models=DAILY_SILVER_MODELS,
        run_label="daily_silver"
    )


    # Task 3: Gold

    gold_task = run_dbt_build.override(
        task_id="build_daily_gold"
    )(
        layer="Gold",
        models=DAILY_GOLD_MODELS,
        run_label="daily_gold"
    )


    # Dependencies

    for ingestion_task in ingestion_tasks:
        ingestion_task >> silver_task

    silver_task >> gold_task
