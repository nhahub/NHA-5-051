<div align="center">

# Real-Time Traffic Analytics
### An End-to-End Data Engineering Platform Using Digitraffic Finland Data

**DEPI Round 5 · Microsoft Data Engineer Track**

<p>
  <img src="https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white" alt="Python 3.12" />
  <img src="https://img.shields.io/badge/Apache_Kafka-4.1.1-231F20?logo=apachekafka&logoColor=white" alt="Apache Kafka 4.1.1" />
  <img src="https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white" alt="PostgreSQL 17" />
  <img src="https://img.shields.io/badge/dbt_Core-1.12.7-FF694B?logo=dbt&logoColor=white" alt="dbt Core 1.12.7" />
  <img src="https://img.shields.io/badge/Apache_Airflow-3.4.0-017CEE?logo=apacheairflow&logoColor=white" alt="Apache Airflow 3.4.0" />
  <img src="https://img.shields.io/badge/Docker_Compose-5.7.1-2496ED?logo=docker&logoColor=white" alt="Docker Compose" />
  <img src="https://img.shields.io/badge/Microsoft_Azure-VM-0078D4?logo=microsoftazure&logoColor=white" alt="Microsoft Azure VM" />
  <img src="https://img.shields.io/badge/Power_BI-Dashboards-F2C811?logo=powerbi&logoColor=black" alt="Power BI" />
</p>

**Static snapshots + dynamic Kafka streams → PostgreSQL → dbt Silver / Gold → Power BI**

</div>

---

## Project at a Glance

Real-Time Traffic Analytics is an end-to-end data engineering platform that ingests traffic and road-context data from [Digitraffic Finland](https://www.digitraffic.fi/en/), processes both reference snapshots and changing event/measurement streams, stores the data centrally in PostgreSQL, and produces analytical models for Power BI.

The architecture deliberately uses **two ingestion patterns**:

- **Static / reference ingestion:** scheduled Python ingestion tasks retrieve the latest reference snapshots and load them directly into PostgreSQL RAW. This path bypasses Kafka and replaces the previous snapshot so that records removed from the source do not remain indefinitely.
- **Dynamic ingestion:** long-running Python producers retrieve changing data using endpoint-specific intervals, publish messages to Apache Kafka, and a Python consumer persists the messages into PostgreSQL RAW.

Apache Airflow coordinates the static ingestion workflows and dbt transformations. The deployed `dynamic_analytics` DAG runs every **10 minutes** and orchestrates downstream dbt model builds; it does not start or manage the Kafka producer and consumer processes.

### Project Highlights

| Metric | Project Result |
|---|---:|
| Core data domains | 7 |
| Dynamic Kafka topics | 8 |
| Captured dynamic Kafka message count | 10.85M+ |
| dbt models | 63 |
| dbt data tests | 245 |
| Python automated test cases | 78 passed |
| Power BI report pages | 7 |
| Airflow DAGs | 3 |

<sub>The 10.85M+ message count is from a captured database / Kafka inspection snapshot, not a live counter or a permanent total. The 78 Python tests and 245 dbt tests are separate test suites and results.</sub>

---

## Contents

- [Business Context](#business-context)
- [Data Domains and Sources](#data-domains-and-sources)
- [Architecture](#architecture)
- [Ingestion Design](#ingestion-design)
- [Kafka Streaming Layer](#kafka-streaming-layer)
- [PostgreSQL and Data Architecture](#postgresql-and-data-architecture)
- [dbt Transformation and Modeling](#dbt-transformation-and-modeling)
- [Airflow Orchestration](#airflow-orchestration)
- [Data Quality and Testing](#data-quality-and-testing)
- [Power BI Dashboards](#power-bi-dashboards)
- [Deployment Environment](#deployment-environment)
- [Technology Stack](#technology-stack)
- [Repository Structure](#repository-structure)
- [Getting Started](#getting-started)
- [Operational Commands](#operational-commands)
- [Security and Configuration](#security-and-configuration)
- [Documentation](#documentation)
- [Team](#team)
- [Acknowledgements](#acknowledgements)

---

## Business Context

Digitraffic exposes multiple independent datasets describing traffic measurements, road conditions, roadworks, maintenance activity, traffic announcements, variable signs, and weather. These datasets have different structures and update behaviors. A single analytical view requires them to be ingested, persisted, standardized, related, and made available for analysis.

This project addresses that engineering challenge by building a repeatable pipeline that:

1. Collects data from the relevant Digitraffic API endpoints.
2. Separates snapshot-oriented reference data from dynamic streams.
3. Preserves incoming data in a centralized PostgreSQL RAW layer.
4. Prepares geographic coordinates where required.
5. Builds structured Silver models and analytical Gold models with dbt.
6. Orchestrates scheduled workflows with Apache Airflow.
7. Exposes Gold datasets to Power BI for traffic and road-context analysis.

The result is an analytical platform, not a traffic-control application. It does not directly control road infrastructure or traffic signals.

---

## Data Domains and Sources

The platform integrates seven main data domains from the Digitraffic Finland APIs.

| Data Domain | Data Coverage |
|---|---|
| **TMS Stations and Sensors** | Traffic measurement stations, sensor definitions, and dynamic traffic measurements. |
| **Weather** | Weather stations, sensor metadata, measured conditions, and forecast sections / forecasts. |
| **Roadworks** | Roadwork announcements, phases, restrictions, working hours, work types, and locations. |
| **Maintenance Routes** | Maintenance route tracking and associated maintenance-task information. |
| **Traffic Announcements** | Traffic announcements, details, and associated features. |
| **DATEX II** | Structured traffic situation and record information delivered in XML. |
| **Variable Signs** | Variable sign state, displayed text, sign types, and message classification. |

Static reference datasets enrich and interpret dynamic measurements and events. Depending on the endpoint, the same domain may have both reference and dynamic datasets.

### Dynamic API Endpoints

Dynamic API responses are processed by the Python Dynamic Producer and published to the corresponding Kafka topics.

| Digitraffic Endpoint | Kafka Topic |
|---|---|
| `/api/tms/v1/stations/data` | `tms.stations.data.raw` |
| `/api/maintenance/v1/tracking/routes/latest` | `maintenance.routes.latest.raw` |
| `/api/traffic-message/v2/traffic-announcements` | `traffic.announcements.raw` |
| `/api/traffic-message/v2/roadworks` | `traffic.roadworks.raw` |
| `/api/variable-sign/v1/signs` | `variable.signs.raw` |
| `/api/traffic-message/v2/traffic-data/datex2-3.7.xml` | `traffic.datex2.raw` |
| `/api/weather/v1/forecast-sections/forecasts` | `weather.forecasts.raw` |
| `/api/weather/v1/stations/data` | `weather.stations.data.raw` |

### Static Reference Endpoints

Static endpoints are retrieved by Python ingestion tasks and loaded directly into PostgreSQL RAW. They do **not** pass through Kafka.

| Digitraffic Endpoint | Reference Dataset |
|---|---|
| `/api/tms/v1/stations` | TMS stations |
| `/api/tms/v1/sensors` | TMS sensors |
| `/api/maintenance/v1/tracking/tasks` | Maintenance task definitions |
| `/api/traffic-message/v2/area-geometries` | Traffic area geometries |
| `/api/traffic-message/v2/locations` | Road locations |
| `/api/traffic-message/v2/locations/types` | Location types and subtypes |
| `/api/weather/v1/stations` | Weather stations |
| `/api/weather/v1/sensors` | Weather sensors |
| `/api/variable-sign/v1/signs/code-descriptions` | Variable sign code descriptions |
| `/api/weather/v2/forecast-sections` | Weather forecast sections |

The `/api/traffic-message/v2/locations/types` response is split into two reference datasets: location types and location subtypes.

**API base URL:** `https://tie.digitraffic.fi`

Useful references: [Digitraffic instructions](https://www.digitraffic.fi/en/support/instructions/) · [Digitraffic OpenAPI specification](https://tie.digitraffic.fi/swagger/openapi.json)

---

## Architecture

The platform is deployed on a **single Microsoft Azure Virtual Machine**. The diagram below distinguishes the two ingestion paths and shows the actual responsibility boundaries between Airflow, Kafka, PostgreSQL, and dbt.

```mermaid
flowchart TB
    API[(Digitraffic Finland APIs)]
    PBI[Power BI]

    subgraph AZURE[Single Microsoft Azure Virtual Machine]
        subgraph STATIC[Static / Reference Ingestion]
            SP[Python Static Ingestion Tasks]
        end

        subgraph DYNAMIC[Dynamic Streaming Ingestion]
            DP[Python Dynamic Producer\nEndpoint-specific fetch schedule]
            K[(Apache Kafka 4.1.1\nKRaft mode)]
            CON[Python Kafka Consumer\n digitraffic-raw-loader-v1]
            DP --> K --> CON
        end

        subgraph DB[PostgreSQL 17]
            RAW[(raw schema)]
            PREP[(prepared schema)]
            SILVER[(silver schema)]
            GOLD[(gold schema)]
        end

        DBT[dbt Core\nSilver / Intermediate / Gold models]
        AF[Apache Airflow 3.4.0\nWorkflow orchestration]

        SP --> RAW
        CON --> RAW
        RAW --> DBT
        PREP --> DBT
        DBT --> SILVER
        SILVER --> DBT
        DBT --> GOLD

        AF -.-> SP
        AF -.-> DBT
    end

    API --> SP
    API --> DP
    GOLD -->|Direct PostgreSQL connection| PBI
```

### Architecture Responsibilities

| Component | Responsibility |
|---|---|
| Digitraffic Finland API | External provider of traffic, road, maintenance, announcement, sign, and weather datasets. |
| Python Static Ingestion | Retrieves reference datasets and writes complete snapshots directly to PostgreSQL RAW. |
| Python Dynamic Producer | Retrieves dynamic API data using endpoint-specific fetch intervals and publishes records to Kafka. |
| Apache Kafka | Buffers dynamic messages between producers and the database consumer. Runs in KRaft mode without ZooKeeper. |
| Python Kafka Consumer | Reads dynamic Kafka topics, writes message batches to PostgreSQL, commits offsets after database persistence, and performs committed-record cleanup. |
| Python Coordinate Preparation | Transforms DATEX II location coordinates from EPSG:3067 to EPSG:4326 and stores prepared coordinates. |
| PostgreSQL | Central persistent store for RAW, Prepared, Silver, and Gold schemas. |
| dbt Core | Builds staging, intermediate, and mart models and runs configured data-quality tests. |
| Apache Airflow | Schedules static ingestion workflows and coordinates dbt transformations. |
| Power BI | Connects directly to PostgreSQL Gold models for reporting and analysis. |

> **Important orchestration boundary:** Airflow coordinates static ingestion tasks and dbt workflows. The Dynamic Producer and Kafka Consumer run independently as long-running Python services on the Azure VM; Airflow does not trigger their message ingestion loop.

---

## Ingestion Design

### 1. Static / Reference Snapshot Ingestion

The static path is designed for reference datasets that represent the latest known state.

1. Airflow triggers the hourly or daily static ingestion workflow.
2. Python calls the assigned Digitraffic reference endpoints.
3. The response is validated and split into one or more configured datasets.
4. Records are prepared with their source keys and metadata.
5. The latest snapshot is staged and replaces the previous snapshot in PostgreSQL RAW.
6. The corresponding dbt Silver models are built, followed by the required Gold models.

Snapshot replacement is intentional: if a record disappears from the latest source snapshot, it should not remain in the current reference table merely because it appeared in an older snapshot.

### 2. Dynamic Kafka Ingestion

The dynamic path captures changing measurements and event data.

1. The Dynamic Producer calls the configured Digitraffic endpoints.
2. API responses are parsed as JSON / GeoJSON or DATEX II XML, as appropriate.
3. Records are extracted and assigned Kafka message keys.
4. Messages are published to the eight dynamic Kafka topics.
5. The Kafka Consumer reads batches and inserts the message envelope and JSONB payload into PostgreSQL RAW.
6. PostgreSQL commits the batch before the consumer commits the corresponding Kafka offsets.
7. The consumer uses committed offsets as safe boundaries for Kafka record cleanup and startup recovery.

The Dynamic Producer reads `src/config/fetch_schedule.json`. Fetch intervals are configured per endpoint and subtype; therefore, the producer does not use a single global polling interval.

### 3. DATEX II Coordinate Preparation

DATEX II XML records can contain location information requiring coordinate conversion. A Python preparation task transforms coordinates from the Finnish projected reference system **EPSG:3067** to geographic **EPSG:4326**. The prepared output is stored in `prepared.datex2_location_coordinates` and consumed by the DATEX II analytical model.

---

## Kafka Streaming Layer

- **Kafka version:** Apache Kafka 4.1.1
- **Metadata mode:** KRaft (ZooKeeper is not used)
- **Dynamic topics:** 8
- **Partitions:** 1 per dynamic topic in the captured deployment configuration
- **Replication factor:** 1 per dynamic topic in the captured deployment configuration
- **Consumer group:** `digitraffic-raw-loader-v1`
- **Consumer batch size:** 500 messages
- **Auto commit:** Disabled; offsets are committed manually after PostgreSQL batch persistence.

The eight dynamic topics are:

```text
maintenance.routes.latest.raw
tms.stations.data.raw
traffic.announcements.raw
traffic.datex2.raw
traffic.roadworks.raw
variable.signs.raw
weather.forecasts.raw
weather.stations.data.raw
```

A captured inspection recorded approximately **10.85 million messages** across these topics. The consumer group showed zero lag at that inspection time. These are point-in-time observations, not guarantees of permanent message volume or zero lag.

---

## PostgreSQL and Data Architecture

The `traffic_analytics` PostgreSQL database separates ingestion, preparation, and analytical models into four schemas.

| Schema | Purpose | Main Producer / Consumer |
|---|---|---|
| `raw` | Original dynamic messages and static snapshot support tables. | Python producers, static ingestion tasks, Kafka Consumer |
| `prepared` | Python-prepared datasets, including DATEX II geographic coordinates. | Python coordinate preparation |
| `silver` | Structured dbt staging models. | dbt |
| `gold` | Intermediate and analytical fact, dimension, bridge, and dictionary models. | dbt |

### RAW Schema

The main dynamic table is `raw.kafka_messages`. It stores a common message envelope and preserves each source payload as JSONB.

Important columns include:

- `id` – generated identity primary key.
- `topic` and `message_key` – Kafka topic and message key.
- `source_endpoint` – originating Digitraffic endpoint.
- `fetched_at` and `ingested_at` – source-fetch and database-ingestion timestamps.
- `record_index` – record position in the source response.
- `source_metadata` and `data` – JSONB source metadata and original record payload.
- `kafka_partition`, `kafka_offset`, and `kafka_timestamp` – Kafka source coordinates and timestamp.

A unique constraint on `(topic, kafka_partition, kafka_offset)` protects the stored message identity against duplicate ingestion. Indexes support lookup by source endpoint, fetch time, and topic.

Static snapshot ingestion also uses:

- `raw.static_snapshot_runs`
- `raw.static_snapshot_staging`

### PREPARED Schema

`prepared.datex2_location_coordinates` stores the prepared DATEX II coordinate output, including the source record identifier and version, the original raw message reference, longitude, latitude, coordinate system, and transformation timestamp.

---

## dbt Transformation and Modeling

The dbt project is named `traffic_analytics`. It uses PostgreSQL schemas as the physical Medallion layers:

```text
PostgreSQL
│
├── raw        Original ingested datasets
├── prepared   Python-prepared datasets
├── silver     dbt staging models
└── gold       dbt intermediate and mart models
```

The folder named `models/staging` is a dbt project folder; it materializes into the PostgreSQL **`silver` schema**. It is not a separate database schema.

### dbt Model Inventory

| Model Group | PostgreSQL Schema | Count |
|---|---|---:|
| Staging models | `silver` | 32 |
| Intermediate models | `gold` | 1 |
| Fact models | `gold` | 13 |
| Dimension models | `gold` | 12 |
| Bridge models | `gold` | 4 |
| Dictionary models | `gold` | 1 |
| **Total dbt models** | | **63** |

The 30 mart models consist of 13 facts, 12 dimensions, 4 bridges, and 1 dictionary. Including the one intermediate model gives 31 Gold models.

Examples of analytical models include:

- `fact_tms_measurements`
- `fact_weather_measurements`
- `fact_weather_forecasts_data`
- `fact_maintenance_routes`
- `fact_roadwork_phases`
- `fact_traffic_announcements`
- `fact_variable_signs`
- `fact_datex2_records`
- `dim_date`, `dim_station`, `dim_weather_station`, and other descriptive dimensions
- Bridge models for maintenance tasks, roadwork locations / work types, and traffic announcement features

### Materialization Strategy

Most staging, intermediate, and mart models use table materialization by default. Two measurement models use incremental append materialization:

| Model | Schema | Strategy | Incremental Watermark |
|---|---|---|---|
| `tms_measurements` | `silver` | Incremental / append | `raw_message_id` greater than the current maximum stored ID |
| `fact_tms_measurements` | `gold` | Incremental / append | `raw_message_id` greater than the current maximum stored ID |

Static reference models use full table rebuilds because the newest snapshot may remove records that existed in an earlier snapshot. They are not treated as append-only historical streams.

### dbt Resources

| Resource | Count |
|---|---:|
| Models | 63 |
| Seeds | 5 |
| Sources | 2 |
| Configured data tests | 245 |

The project uses the dbt PostgreSQL adapter to execute transformations in PostgreSQL. dbt defines models, dependencies, and validation rules; PostgreSQL remains the storage and query engine.

---

## Airflow Orchestration

Apache Airflow 3.4.0 runs with **LocalExecutor** and coordinates three main DAGs.

| DAG ID | Schedule | Workflow |
|---|---|---|
| `static_reference_hourly` | `0 * * * *` | 4 parallel static ingestion tasks → hourly Silver build → hourly Gold build |
| `static_reference_daily` | `0 2 * * *` | 6 parallel static ingestion tasks → daily Silver build → daily Gold build |
| `dynamic_analytics` | Every 10 minutes | Dynamic Silver → intermediate / required dimensions → bridges → dynamic Gold |

Schedules use the project's configured `Africa/Cairo` timezone.

### Workflow Responsibilities

- **Hourly static DAG:** retrieves TMS station and sensor references and weather station and sensor references. The four ingestion tasks run in parallel, followed by the required Silver and Gold builds.
- **Daily static DAG:** retrieves maintenance tasks, area geometries, locations, location types / subtypes, variable-sign code descriptions, and forecast sections. The six ingestion tasks run in parallel, followed by the required Silver and Gold builds.
- **Dynamic analytics DAG:** runs the dbt transformations for dynamic source models and their downstream intermediate, bridge, and fact models. It does not ingest Kafka messages or start the producer / consumer services.

The Dynamic Producer and Kafka Consumer are maintained separately as long-running processes on the Azure VM.

---

## Data Quality and Testing

The project uses both Python automated tests and dbt data-quality tests.

### Python Automated Tests

The prepared `pytest` suite contains **78 passing test cases** across the following areas:

- Kafka string-key and JSON-value serialization.
- Dynamic API response parsing, GeoJSON / DATEX II extraction, and message-key generation.
- Dynamic PostgreSQL message validation, batch commit, and rollback behavior.
- Kafka consumer manual-commit configuration and PostgreSQL-before-Kafka offset ordering.
- Static endpoint response preparation and dataset splitting.
- Static snapshot validation, replacement, and rollback behavior.
- Coordinate conversion and DATEX II coordinate preparation.
- Airflow schedule and dbt task dependency configuration.
- dbt project metadata and model inventory checks.

Run the Python suite with:

```bash
python -m pip install -r requirements-dev.txt
PYTHONPATH=. pytest -q
```

Recorded result: **78 passed**. The test suite uses mocks / test shims at external service boundaries where appropriate; it does not write to the deployed Azure services or call live Digitraffic endpoints.

### dbt Data Tests

The dbt project contains 245 configured tests, including:

- Not-null checks for required attributes.
- Uniqueness checks for single-column and composite business keys.
- Relationship checks between fact / intermediate models and dimensions.
- Accepted-value checks for controlled categories.
- Singular SQL assertions for domain-specific data conditions, including DATEX II coordinate validation.

A captured full dbt build completed with all **245 configured data tests passing**. The recorded build summary was 313 successful operations, 0 warnings, 0 errors, 0 skipped, and 0 no-op operations in 77.81 seconds. The 313 operations represent 5 seeds + 63 models + 245 tests; they are not 313 tests.

The dbt tests require a PostgreSQL development / test target containing the required source data. Run them only against a dedicated non-production target:

```bash
cd dbt_project
dbt test --profiles-dir "$HOME/.dbt" --target test
```

### Continuous Integration

A GitHub Actions workflow is provided at `.github/workflows/tests.yml` to run the Python test suite on pushes and pull requests targeting `main`. The workflow becomes active after the workflow and test files are committed to the GitHub repository. The recorded local test run should not be described as a GitHub-hosted workflow run.

---

## Power BI Dashboards

Power BI connects **directly to the PostgreSQL Gold schema** and presents seven report pages. The report file is stored in the repository at `powerbi/Traffic_Annalytics_Dashboard.pbix`.

| Page | Analytical Focus |
|---|---|
| **Traffic Overview** | High-level traffic summary, station activity, and roadworks overview. |
| **Traffic & Sensors** | Traffic measurements, station comparisons, speed, and traffic-flow analysis. |
| **Weather Analysis** | Weather measurements, forecast conditions, and road-condition analysis. |
| **Roadworks & Events** | Roadwork activity, traffic announcements, event details, and geographic distribution. |
| **Data Health** | Data coverage, station / sensor reporting, forecast reliability, and selected data-quality indicators. |
| **Maintenance Analysis** | Maintenance task types, activity timing, records, event duration, and geographic concentration. |
| **Locations & Signs** | Road-location references, variable-sign messages, and geographic views of stations and signs. |

### Dashboard Previews

<details open>
<summary><strong>Traffic Overview</strong></summary>

![Traffic Overview dashboard](docs/assets/dashboards/traffic-overview.jpg)
</details>

<details>
<summary><strong>Traffic &amp; Sensors</strong></summary>

![Traffic and Sensors dashboard](docs/assets/dashboards/traffic-and-sensors.jpg)
</details>

<details>
<summary><strong>Weather Analysis</strong></summary>

![Weather Analysis dashboard](docs/assets/dashboards/weather-analysis.jpg)
</details>

<details>
<summary><strong>Roadworks &amp; Events</strong></summary>

![Roadworks and Events dashboard](docs/assets/dashboards/roadworks-and-events.jpg)
</details>

<details>
<summary><strong>Data Health</strong></summary>

![Data Health dashboard](docs/assets/dashboards/data-health.jpg)
</details>

<details>
<summary><strong>Maintenance Analysis</strong></summary>

![Maintenance Analysis dashboard](docs/assets/dashboards/maintenance-analysis.jpg)
</details>

<details>
<summary><strong>Locations &amp; Signs</strong></summary>

![Locations and Signs dashboard](docs/assets/dashboards/locations-and-signs.jpg)
</details>

The report includes page-specific filters and Reset Page controls. The screenshots above are from the project's Power BI report pages.

---

## Deployment Environment

The project is deployed on a **single Microsoft Azure Virtual Machine**. The core data engineering runtime and infrastructure services operate on this VM.

### Azure VM Specifications

| Item | Deployed Environment |
|---|---|
| Cloud provider | Microsoft Azure |
| Operating system | Ubuntu 24.04.5 LTS |
| CPU | 2 vCPU |
| Memory | Approximately 8 GB (7.7 GiB reported) |
| Root disk | 61 GB |
| Docker Engine | 29.10.0 |
| Docker Compose | 5.7.1 |

### Containerized Services

Docker Compose manages the infrastructure and Airflow services, including:

- Apache Kafka 4.1.1 in KRaft mode.
- PostgreSQL 17 (`postgres:17-bookworm`).
- Airflow initialization / metadata migration.
- Airflow API server.
- Airflow scheduler.
- Airflow DAG processor.
- Airflow triggerer.

The Airflow image is based on `apache/airflow:3.4.0-python3.12`. dbt Core and the PostgreSQL adapter execute within the Airflow runtime.

The Dynamic Producer and Kafka Consumer run on the same Azure VM as separate long-running Python services. The deployed service units are `dynamic-producer.service` and `raw-consumer.service`.

### Deployment Notes

- PostgreSQL and Kafka data are stored in persistent Docker volumes.
- Airflow's API server is bound to `127.0.0.1:8080` in the Compose configuration. Remote access should use an approved secure access method; do not expose the service publicly without additional controls.
- The dbt `profiles.yml` contains database connection settings and is mounted into the Airflow runtime. It must remain outside version control.
- The Compose file contains deployment-specific host mounts and external volume names. When reproducing the stack on another machine, update those paths / volume declarations for that environment.

---

## Technology Stack

| Technology | Version / Configuration | Purpose |
|---|---|---|
| Python | Python 3.12 in the Airflow runtime image | API ingestion, Kafka integration, loaders, and coordinate preparation |
| Requests | 2.34.2 | HTTP API communication |
| xmltodict | 1.0.4 | DATEX II XML parsing |
| kafka-python | 3.0.13 | Kafka producer / consumer clients |
| Apache Kafka | 4.1.1 · KRaft | Dynamic message streaming |
| PostgreSQL | 17 · `postgres:17-bookworm` | Central data storage |
| psycopg | 3.3.9 | PostgreSQL connectivity |
| dbt Core | 1.12.7 | SQL transformation and data modeling |
| dbt-postgres | 1.11.0 | dbt PostgreSQL adapter |
| Apache Airflow | 3.4.0 · LocalExecutor | Workflow orchestration |
| PyProj | 3.8.0 | Coordinate reference-system conversion |
| Docker Engine | 29.10.0 | Container runtime |
| Docker Compose | 5.7.1 | Multi-container service management |
| Microsoft Azure VM | Ubuntu 24.04.5 LTS | Deployment host |
| Microsoft Power BI | PBIX report | Dashboards and analysis |

---

## Repository Structure

```text
NHA-5-051/
│
├── dags/
│   ├── dynamic_traffic_analytics_dag.py
│   └── static_reference_ingestion_dag.py
│
├── src/
│   ├── config/
│   │   ├── fetch_schedule.json
│   │   └── settings.py
│   ├── producers/
│   │   └── dynamic_producer.py
│   ├── consumers/
│   │   └── raw_consumer.py
│   ├── ingestion/
│   │   └── static_reference_ingestion.py
│   ├── database/
│   │   ├── coordinate_preparation.py
│   │   ├── raw_dynamic_postgres_loader.py
│   │   ├── raw_static_postgres_loader.py
│   │   └── raw_schema.py
│   └── utils/
│       ├── coordinate_converter.py
│       └── kafka_serializers.py
│
├── dbt_project/
│   ├── macros/
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   ├── seeds/
│   ├── tests/
│   ├── dbt_project.yml
│   ├── packages.yml
│   └── package-lock.yml
│
├── tests/
│   ├── conftest.py
│   └── test_*.py
│
├── docs/
│   ├── 01_Project_Planning/
│   ├── 02_Lecturer_Review/
│   ├── 03_Requirements/
│   ├── 04_Analysis_Design/
│   ├── 05_Implementation/
│   ├── 06_Testing_QA/
│   ├── 07_Final_Phase/
│   └── assets/
│       └── dashboards/
│
├── powerbi/
│   └── Traffic_Annalytics_Dashboard.pbix
│
├── .github/
│   └── workflows/
│       └── tests.yml
│
├── .env.example
├── .gitignore
├── Dockerfile.airflow
├── docker-compose.yml
├── requirements.txt
├── requirements-dev.txt
├── TESTING.md
└── README.md
```

---

## Getting Started

The project is deployed on Azure. The following instructions describe the repository setup and the checks available to developers. A local reproduction of the complete deployment requires environment-specific configuration because the Compose file includes host mounts, named volumes, and an external dbt profile.

### Prerequisites

- Git
- Python 3.12 for the Airflow runtime / application environment
- Docker Engine and Docker Compose
- PostgreSQL client utilities (for database administration)
- A dbt PostgreSQL profile for the target database

### 1. Clone the Repository

```bash
git clone https://github.com/nhahub/NHA-5-051.git
cd NHA-5-051
```

### 2. Configure Environment Variables

Create a local environment file:

```bash
cp .env.example .env
```

Set the PostgreSQL and Kafka values in `.env`. The Compose deployment also requires the Airflow-specific secrets below; these are intentionally not stored in the repository:

```dotenv
AIRFLOW_DB_PASSWORD_URLENCODED=<URL-encoded-password-for-the-airflow-metadata-db>
AIRFLOW_FERNET_KEY=<generated-fernet-key>
AIRFLOW_JWT_SECRET=<strong-random-secret>
AIRFLOW_API_SECRET_KEY=<strong-random-secret>
```

Generate a Fernet key with:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Generate separate random values for the JWT and API secrets. Do not reuse the Fernet key or commit any generated secret.

The Compose configuration points Airflow to a separate PostgreSQL metadata database named `airflow`, while the project database is `traffic_analytics`. Ensure the Airflow metadata role and database exist and that the password matches `AIRFLOW_DB_PASSWORD_URLENCODED`.

### 3. Configure the dbt Profile

The dbt profile is external to the repository and is mounted into the Airflow container. A development profile for the Docker network follows this pattern:

```yaml
traffic_analytics:
  target: dev
  outputs:
    dev:
      type: postgres
      host: postgres
      port: 5432
      user: "{{ env_var('DB_USER') }}"
      password: "{{ env_var('DB_PASSWORD') }}"
      dbname: traffic_analytics
      schema: silver
      threads: 4
```

Place the profile at the host path configured by the `profiles.yml` bind mount in `docker-compose.yml`. Do not store this file or database credentials in Git.

### 4. Validate and Start Infrastructure

Before starting the full stack on a different machine:

1. Review and update host-specific bind mounts in `docker-compose.yml`.
2. Review the external Kafka and PostgreSQL Docker volume names; create them or change them to Compose-managed volumes for a new environment.
3. Ensure the required Airflow metadata database and role are present.
4. Validate the rendered Compose configuration.

```bash
docker compose config
docker compose up -d
docker compose ps
```

### 5. Run the Python Services

After Kafka and PostgreSQL are available and the environment variables are configured, the dynamic processes can be run manually during development:

```bash
# Terminal 1 — Dynamic Producer
python -m src.producers.dynamic_producer

# Terminal 2 — Kafka Consumer
python -m src.consumers.raw_consumer
```

On the deployed Azure VM, these processes are managed by systemd:

```bash
sudo systemctl status dynamic-producer.service
sudo systemctl status raw-consumer.service
```

Static reference ingestion is invoked by the Airflow static DAGs rather than by a separate `static_producer.py` module.

### 6. Run dbt Models

Configure `profiles.yml` for the target PostgreSQL database, then run:

```bash
cd dbt_project
dbt deps
dbt debug
dbt build
```

Use a dedicated development target when running dbt tests. Do not run destructive or rebuild operations against production unless that is the intended operational procedure.

### 7. Run Python Tests

The lightweight Python test suite uses mocks / test shims for external service boundaries:

```bash
python -m pip install -r requirements-dev.txt
PYTHONPATH=. pytest -q
python -m compileall -q src dags tests
```

### 8. Open the Power BI Report

Open `powerbi/Traffic_Annalytics_Dashboard.pbix` in Power BI Desktop. Configure the PostgreSQL connection for the environment that hosts the Gold schema. The PBIX file is included in the repository; database credentials and private connection details are not.

---

## Operational Commands

### Docker Compose

```bash
# List service state
docker compose ps

# Follow infrastructure logs
docker compose logs -f kafka postgres

# Follow Airflow scheduler logs
docker compose logs -f airflow-scheduler

# Stop containers without deleting persistent volumes
docker compose down
```

Avoid `docker compose down -v` unless deletion of persistent Kafka and PostgreSQL data is explicitly intended.

### systemd Services on the Azure VM

```bash
# Check both dynamic ingestion services
sudo systemctl status dynamic-producer.service raw-consumer.service

# Follow producer logs
sudo journalctl -u dynamic-producer.service -f

# Follow consumer logs
sudo journalctl -u raw-consumer.service -f
```

### dbt

```bash
cd dbt_project

# Resolve packages
dbt deps

# Check connection and profile
dbt debug

# Build models and run applicable tests
dbt build

# Run data tests only
dbt test
```

---

## Security and Configuration

- Keep `.env`, `profiles.yml`, database passwords, Airflow signing keys, and API secrets out of version control.
- Use `.env.example` only as a variable-name reference; replace placeholder values in a private `.env` file.
- Do not expose PostgreSQL, Kafka, or the Airflow API server to untrusted networks.
- The current Compose configuration binds the Airflow API server to localhost. Use approved secure access controls for remote administration.
- Use a dedicated non-production PostgreSQL target for dbt tests and development experiments.
- Preserve persistent volumes when restarting services. Removing volumes deletes stored Kafka / PostgreSQL data.

---

## Documentation

The repository's `docs/` directory organizes supporting material across the project lifecycle:

| Area | Contents |
|---|---|
| Project Planning | Master project plan and planning material. |
| Lecturer Review | Initial proposal / review material. |
| Requirements | Requirements gathering documentation. |
| Analysis & Design | Literature review, architecture, database design, and system behavior. |
| Implementation | Implementation notes and project infographic. |
| Testing & QA | Risk assessment and testing / quality assurance material. |
| Final Phase | Final presentation and project deliverables. |

The PBIX report is stored in `powerbi/`, and dashboard previews used in this README are stored in `docs/assets/dashboards/`.

---

## Team

| Team Member | Responsibility |
|---|---|
| Amr Mahmoud | Team Lead · Architecture |
| Mohamed Ibrahim | Python · Kafka · Data Ingestion |
| Mohamed Saleh | PostgreSQL · dbt · Data Modeling |
| Mohsen Khalaf | Testing · Validation |
| Bassent Magdy | Power BI · BI Analytics |
| Kerolos Ahdy | Docker · Azure · DevOps |

---

## Acknowledgements

Developed as a DEPI Round 5 graduation project under the **Microsoft Data Engineer Track**. The platform uses publicly accessible traffic-related datasets provided by [Digitraffic Finland](https://www.digitraffic.fi/en/).

---

## License

No open-source license is currently specified in this repository. Unless a `LICENSE` file is added, the project should be treated as “all rights reserved”; do not assume that reuse or redistribution is permitted.

---

<div align="center">

**Real-Time Traffic Analytics · DEPI Round 5 · Microsoft Data Engineer Track**

</div>
