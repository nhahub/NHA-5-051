
import logging
import os
import subprocess

from datetime import timedelta

import pendulum

from airflow.sdk import DAG, task


logger = logging.getLogger(__name__)


# ==========================================
# DBT Configuration
# ==========================================

DBT_EXECUTABLE = "/home/airflow/.local/bin/dbt"
DBT_PROJECT_DIR = "/opt/airflow/dbt_project"
DBT_PROFILES_DIR = "/home/airflow/.dbt"

DBT_PROFILE = "traffic_analytics"
DBT_TARGET = "dev"


# ==========================================
# Dynamic Silver Models
# ==========================================

DYNAMIC_SILVER_MODELS = [

    # Maintenance
    "maintenance_routes",
    "maintenance_route_tasks",

    # Roadworks
    "traffic_roadworks",
    "roadwork_announcements",
    "roadwork_phases",
    "roadwork_restrictions",
    "roadwork_working_hours",
    "roadwork_work_types",
    "roadwork_announcement_features",

    # TMS
    "tms_station_data",
    "tms_measurements",

    # Traffic Messages
    "traffic_announcements",
    "traffic_announcement_details",
    "traffic_announcement_features",

    # DATEX2
    "datex2_situation_records",
    "datex2_record_details",
    "datex2_record_locations",

    # Variable Signs
    "variable_signs",

    # Weather
    "weather_station_data",
    "weather_measurements",
    "weather_forecasts_data",
]


# ==========================================
# Intermediate & Dynamic Dimensions
# ==========================================

DYNAMIC_INTERMEDIATE_MODELS = [
    "int_variable_sign_message_classification",
]

DYNAMIC_DIMENSION_MODELS = [
    "dim_date",
    "dim_variable_sign",
    "dim_roadwork_restriction",
]

DYNAMIC_INTERMEDIATE_DIMENSION_MODELS = (
    DYNAMIC_INTERMEDIATE_MODELS
    + DYNAMIC_DIMENSION_MODELS
)


# ==========================================
# Dynamic Bridges
# ==========================================

DYNAMIC_BRIDGE_MODELS = [
    "bridge_maintenance_route_tasks",
    "bridge_roadwork_locations",
    "bridge_roadwork_phase_work_types",
    "bridge_traffic_announcement_features",
]


# ==========================================
# Dynamic Gold Facts
# ==========================================

DYNAMIC_GOLD_MODELS = [

    "fact_datex2_records",

    "fact_maintenance_routes",

    "fact_roadwork_phases",
    "fact_roadwork_restrictions",
    "fact_roadwork_working_hours",
    "fact_roadwork_announcement_features",

    "fact_tms_measurements",

    "fact_traffic_announcements",
    "fact_traffic_announcement_details",

    "fact_variable_signs",
    "fact_variable_sign_text",

    "fact_weather_measurements",
    "fact_weather_forecasts_data",
]


# ==========================================
# DBT Build Task
# ==========================================

@task(
    retries=1,
    retry_delay=timedelta(minutes=5),
    pool="dbt_postgres_pool",
)
def run_dynamic_dbt(
    layer: str,
    models: list,
    run_label: str,
):

    logger.info(
        "Starting Dynamic DBT %s | Models: %s",
        layer,
        models,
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

        "--profile",
        DBT_PROFILE,

        "--target",
        DBT_TARGET,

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
        command,
    )

    subprocess.run(
        command,
        cwd=DBT_PROJECT_DIR,
        check=True,
        text=True,
    )

    logger.info(
        "Dynamic DBT %s completed successfully.",
        layer,
    )


# ==========================================
# Dynamic Analytics DAG
# ==========================================

with DAG(
    dag_id="dynamic_analytics",

    description=(
        "Dynamic Silver, Intermediate, "
        "Dimensions, Bridges and Gold"
    ),

    # Enable the 2-minute schedule after
    # measuring the first successful runs.
    schedule="*/10 * * * *",

    start_date=pendulum.datetime(
        2026, 12, 3, tz="Africa/Cairo"
    ),

    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,

    default_args={
        "owner": "traffic-analytics",
    },

    tags=[
        "dynamic",
        "analytics",
        "silver",
        "gold",
        "dbt",
    ],

) as dynamic_dag:

    # Phase 1: Dynamic Silver

    silver_task = run_dynamic_dbt.override(
        task_id="build_dynamic_silver"
    )(
        layer="Silver",
        models=DYNAMIC_SILVER_MODELS,
        run_label="dynamic_silver",
    )


    # Phase 2: Intermediate & Dimensions

    intermediate_dimensions_task = run_dynamic_dbt.override(
        task_id="build_dynamic_intermediate_dimensions"
    )(
        layer="Intermediate_Dimensions",
        models=DYNAMIC_INTERMEDIATE_DIMENSION_MODELS,
        run_label="dynamic_intermediate_dimensions",
    )


    # Phase 3: Bridges

    bridges_task = run_dynamic_dbt.override(
        task_id="build_dynamic_bridges"
    )(
        layer="Bridges",
        models=DYNAMIC_BRIDGE_MODELS,
        run_label="dynamic_bridges",
    )


    # Phase 4: Gold Facts

    gold_task = run_dynamic_dbt.override(
        task_id="build_dynamic_gold"
    )(
        layer="Gold",
        models=DYNAMIC_GOLD_MODELS,
        run_label="dynamic_gold",
    )


    # Dependencies

    silver_task >> intermediate_dimensions_task

    intermediate_dimensions_task >> bridges_task

    bridges_task >> gold_task
