# 🚀 Real-Time Traffic Analytics Using Azure
### DEPI Data Engineering Track | End-to-End Data Pipeline

![Python](https://img.shields.io/badge/Python-3.10+-blue?logo=python)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-Streaming-black?logo=apache-kafka)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Database-blue?logo=postgresql)
![dbt](https://img.shields.io/badge/dbt_Core-Transformation-orange?logo=dbt)
![Docker](https://img.shields.io/badge/Docker-Containerization-blue?logo=docker)
![Power BI](https://img.shields.io/badge/Power_BI-Visualization-yellow?logo=power-bi)

---


An end-to-end data engineering project that collects, processes, stores, and transforms real-time traffic data from the **Digitraffic Finland API** to support traffic analytics and data-driven insights.

The project focuses on traffic measurements, road maintenance, roadworks, variable signs, and weather conditions using a modern data engineering architecture.

---

## 📌 Project Overview

The goal of this project is to build a scalable data pipeline that continuously collects traffic-related data from Digitraffic Finland and prepares it for analytical use.

The pipeline uses Python for data ingestion, Apache Kafka for streaming, PostgreSQL for data storage, and dbt for data transformation and modeling.

The processed data is organized into analytical models that can be used by Power BI to explore traffic conditions and identify patterns related to roadworks, maintenance activities, and weather conditions.

### Key Objectives

- Collect static and dynamic traffic data from Digitraffic Finland APIs.
- Build Python producers to fetch data from multiple API endpoints.
- Use Apache Kafka with KRaft for message streaming.
- Store incoming messages in PostgreSQL Raw Layer.
- Transform raw data into structured Silver and Gold layers using dbt.
- Prepare analytical data models for reporting and visualization.
- Use Apache Airflow to orchestrate pipeline workflows.
- Deploy the orchestration environment on an Azure Virtual Machine.

---

## 🏗️ System Architecture

The architecture separates static and dynamic data ingestion, uses Kafka for message streaming, and PostgreSQL as the central storage layer.

```mermaid
flowchart TD
    A[Digitraffic Finland API]

    A --> B[Python Static Producer]
    A --> C[Python Dynamic Producer]

    B --> D[Apache Kafka - KRaft]
    C --> D

    D --> E[Python Kafka Consumer]
    E --> F[(PostgreSQL Database)]

    F --> G[Raw Layer]
    G --> H[Silver Layer - dbt]
    H --> I[Gold Layer - dbt]

    I --> J[Power BI Dashboard]

    subgraph Azure_VM["Azure Virtual Machine - Planned Deployment"]
        K[Apache Airflow]
    end

    K -. Workflow Orchestration .-> B
    K -. Workflow Orchestration .-> C
    K -. Workflow Orchestration .-> E
    K -. dbt Execution .-> H
```

### Architecture Components

| Component | Responsibility |
|---|---|
| Digitraffic API | Provides traffic, roadworks, maintenance, weather, and other traffic-related data. |
| Static Producer | Collects reference and relatively static datasets. |
| Dynamic Producer | Periodically fetches changing traffic and weather data. |
| Apache Kafka | Handles message streaming between producers and consumers using KRaft mode. |
| Kafka Consumer | Reads Kafka messages and forwards them to PostgreSQL. |
| PostgreSQL | Stores ingested data in the Raw Layer. |
| dbt Silver Layer | Cleans, standardizes, and structures raw data. |
| dbt Gold Layer | Builds analytical models for reporting and analysis. |
| Power BI | Connects to analytical models for visualization and reporting. |
| Apache Airflow | Will orchestrate and schedule pipeline workflows. |
| Azure Virtual Machine | Planned cloud environment for deploying Airflow and related services. |

> **Deployment Note:** The pipeline is currently developed and tested in a local environment. Apache Airflow deployment on an Azure Virtual Machine is part of the planned cloud deployment phase.

---

## 🛠️ Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data ingestion and processing |
| Requests | API communication |
| JSON / XML | Handling API response formats |
| xmltodict | XML data parsing |
| Apache Kafka | Real-time data streaming |
| Kafka KRaft | Kafka metadata management without ZooKeeper |
| PostgreSQL 17 | Relational database and raw data storage |
| SQL | Data querying and transformation |
| dbt Core | Data transformation and modeling |
| PyProj | Coordinate reference system conversion |
| Docker | Containerization |
| Docker Compose | Managing local services |
| Power BI | Data visualization and reporting |
| Apache Airflow | Workflow orchestration |
| Microsoft Azure VM | Planned cloud deployment environment |

---

## 📡 Data Sources

The project uses multiple endpoints from the Digitraffic Finland API.

The collected datasets cover several aspects of road traffic and infrastructure.

| Data Category | Description |
|---|---|
| Traffic Measurement Stations | Station information and current traffic measurements |
| Traffic Sensors | Sensor metadata and measurement definitions |
| Maintenance Tasks | Road maintenance task information |
| Maintenance Routes | Information about maintenance routes |
| Roadworks | Roadwork locations and related information |
| Traffic Announcements | Traffic-related announcements and messages |
| Variable Signs | Variable traffic signs and their displayed information |
| Weather Stations | Weather station information and measurements |
| Weather Forecasts | Forecast data and related road sections |
| DATEX II | Structured traffic information provided in XML format |

### API Documentation

- [Digitraffic API Instructions](https://www.digitraffic.fi/en/support/instructions/)
- [Digitraffic OpenAPI Specification](https://tie.digitraffic.fi/swagger/openapi.json)

---

## 🔄 Data Pipeline

The pipeline is divided into several stages:

### 1. Data Ingestion

Python producers collect data from the Digitraffic API.

Two ingestion approaches are used:

- **Static Producer:** Collects reference datasets that do not require frequent updates.
- **Dynamic Producer:** Periodically fetches datasets that change over time according to their configured fetch intervals.

### 2. Message Streaming

Apache Kafka receives messages from the Python producers.

The project uses Kafka in **KRaft mode**, without requiring ZooKeeper.

Kafka topics are organized according to the ingested data categories.

### 3. Data Consumption

A Python Kafka consumer reads messages from the configured topics and loads them into PostgreSQL.

The incoming records are stored in the Raw Layer while preserving the original source data.

### 4. Data Transformation

dbt transforms the raw data through two main layers:

- **Silver Layer:** Data cleaning, standardization, parsing, and preparation.
- **Gold Layer:** Analytical models designed to support reporting and business analysis.

### 5. Data Visualization

Power BI will connect to the Gold Layer to visualize traffic-related metrics and insights.

### 6. Workflow Orchestration

Apache Airflow will be used to coordinate and schedule pipeline workflows.

The planned Airflow environment will run on an Azure Virtual Machine.

Airflow will manage workflow execution and dependencies, while Kafka will continue handling message streaming.

---

## 🗄️ Data Modeling

The project follows a layered data architecture.

| Layer | Description |
|---|---|
| Raw | Stores ingested source messages in PostgreSQL. |
| Silver | Contains cleaned, standardized, and structured data models. |
| Gold | Contains analytical models prepared for reporting and visualization. |

### Raw Layer
- Stores incoming API messages.
- Preserves source data for downstream processing.
- Acts as the initial storage layer for the pipeline.

### Silver Layer
- Parses and structures JSON and XML data.
- Handles missing and inconsistent values.
- Standardizes data types and formats.
- Prepares data for analytical modeling.

### Gold Layer
- Contains analytical fact and dimension models.
- Organizes data for reporting and analysis.
- Supports traffic, roadworks, maintenance, and weather analysis.

---

## 📁 Project Structure

```text
real-time-traffic-analytics/
│
├── dbt_project/
│   ├── macros/
│   ├── models/
│   │   ├── silver/
│   │   └── gold/
│   ├── seeds/
│   ├── tests/
│   ├── dbt_project.yml
│   ├── packages.yml
│   └── package-lock.yml
│
├── docs/
│   ├── 01_Project_Planning/
│   ├── 02_Lecturer_Review/
│   ├── 03_Requirements/
│   ├── 04_Analysis_Design/
│   ├── 05_Implementation/
│   ├── 06_Testing_QA/
│   └── 07_Final_Phase/
│
├── powerbi/
│
├── src/
│   ├── config/
│   │   ├── fetch_schedule.json
│   │   └── settings.py
│   │
│   ├── consumers/
│   │   └── raw_consumer.py
│   │
│   ├── database/
│   │   ├── coordinate_preparation.py
│   │   └── raw_postgres_loader.py
│   │
│   ├── producers/
│   │   ├── dynamic_producer.py
│   │   ├── main.py
│   │   ├── static_producer.py
│   │   └── update_times_fetcher.py
│   │
│   └── utils/
│       ├── coordinate_converter.py
│       ├── kafka_serializers.py
│       └── __init__.py
│
├── .env.example
├── .gitignore
├── docker-compose.yml
├── requirements.txt
└── README.md
```

---

## ⚙️ Getting Started

Follow these steps to run the project locally.

### Prerequisites

Make sure the following tools are installed:

- Python 3.10+
- Docker Desktop
- Docker Compose
- Git

### 1. Clone the Repository

```bash
git clone https://github.com/nhahub/NHA-5-051
```

Navigate to the project directory:

```bash
cd real-time-traffic-analytics
```

### 2. Create a Virtual Environment

```bash
python -m venv .venv
```

Activate it on Windows:

```powershell
.venv\Scripts\Activate.ps1
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure Environment Variables

Create a `.env` file from the provided example:

```powershell
Copy-Item .env.example .env
```

Update the environment variables according to your local configuration.

> Do not commit your `.env` file or expose credentials in the repository.

### 5. Start Docker Services

Start the required infrastructure services:

```bash
docker compose up -d
```

Check the running containers:

```bash
docker compose ps
```

### 6. Run the Static Producer

```bash
python -m src.producers.static_producer
```

### 7. Run the Dynamic Producer

```bash
python -m src.producers.main
```

### 8. Run the Kafka Consumer

Open another terminal, activate the virtual environment, and run:

```bash
python -m src.consumers.raw_consumer
```

The consumer will read messages from the configured Kafka topics and load them into PostgreSQL.

---

## 🧪 dbt Setup and Execution

The dbt project is located inside the `dbt_project` directory.

Navigate to it:

```bash
cd dbt_project
```

Install dbt packages:

```bash
dbt deps
```

Make sure your dbt PostgreSQL profile is configured correctly before running the models.

Run the models:

```bash
dbt run
```

Run data tests:

```bash
dbt test
```

The resulting models are organized into Silver and Gold layers.

> The dbt `profiles.yml` file should be configured in the appropriate dbt profiles directory and should not contain credentials committed to GitHub.

---

## ☁️ Cloud Deployment & Workflow Orchestration

The project is designed to extend from local development to a cloud-based environment using Microsoft Azure.

### Planned Azure Deployment

An Azure Virtual Machine will be used to host the cloud deployment environment.

### Apache Airflow

Apache Airflow will be introduced as the workflow orchestration tool.

Its responsibilities will include:

- Scheduling pipeline workflows.
- Managing task dependencies.
- Coordinating producer and consumer execution.
- Triggering dbt transformation workflows.
- Monitoring workflow execution and failures.

### Kafka and Airflow Responsibilities

Kafka and Airflow serve different purposes in the architecture:

| Technology | Responsibility |
|---|---|
| Apache Kafka | Streaming and transferring messages between producers and consumers. |
| Apache Airflow | Orchestrating and scheduling pipeline workflows. |

Airflow will not replace Kafka. Kafka will continue to handle message streaming, while Airflow will coordinate the execution of the overall data pipeline.

> **Current Status:** Azure VM deployment and Airflow integration are planned stages and should not be considered completed components of the current local implementation.

---

## 📊 Power BI

Power BI is intended to connect to the Gold Layer in PostgreSQL.

The analytical models will support reporting and visualization of:

- Traffic measurements and trends.
- Traffic conditions across measurement stations.
- Roadworks and their locations.
- Maintenance activities.
- Weather conditions and forecasts.
- Relationships between traffic conditions and road-related events.

The `powerbi/` directory is reserved for project dashboards and related Power BI files.

---

## 📚 Project Documentation

The `docs/` directory contains project documentation organized into seven phases:

1. Project Planning
2. Lecturer Review
3. Requirements
4. Analysis & Design
5. Implementation
6. Testing & Quality Assurance
7. Final Phase

These documents cover the project lifecycle, from initial planning and requirements gathering to implementation and testing.

---

## 👥 Team Members

| Team Member | Role |
|---|---|
| Amr Mahmoud | Team Lead & Architecture |
| Mohamed Ibrahim | API Ingestion & Python Producers |
| Mohsen Khalaf | Testing & Validation |
| Mohamed Saleh | PostgreSQL & dbt |
| Basant Magdy | Power BI & Data Visualization |
| Kerolos Ahdy | DevOps & Azure VM / Airflow Infrastructure |

---

## 🎯 Project Goals

The project aims to demonstrate practical implementation of modern data engineering concepts, including:

- API data ingestion.
- Static and dynamic data processing.
- Real-time data streaming with Apache Kafka.
- Kafka KRaft architecture.
- PostgreSQL database design.
- Data transformation using dbt.
- Layered data architecture.
- Workflow orchestration using Apache Airflow.
- Cloud infrastructure deployment using Microsoft Azure.
- Analytical reporting using Power BI.

---

## 📄 License

This project was developed as part of the DEPI Graduation Project.