# 🛢️ Sensor Monitoring System — Oil & Gas ETL Pipeline

An end-to-end data engineering project simulating a real-world industrial sensor monitoring system for the oil & gas industry. The pipeline covers the full data lifecycle: synthetic data generation, ETL processing, anomaly detection, automated orchestration via Apache Airflow, and real-time visualization through Grafana dashboards — all containerized with Docker.

---

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Features](#features)
- [Getting Started](#getting-started)
- [Usage](#usage)
- [Database Schema](#database-schema)
- [Analytical Queries](#analytical-queries)
- [Grafana Dashboard](#grafana-dashboard)

---

## Overview

This project simulates an oil & gas facility sensor network monitoring the following physical parameters in real time:

| Sensor Type | Unit | Normal Range |
|---|---|---|
| Temperature | °C | 20.0 – 120.0 |
| Pressure | psi | 50.0 – 300.0 |
| Flow Rate | m³/h | 10.0 – 100.0 |
| Vibration | mm/s | 0.1 – 2.0 |
| Level | m | 1.0 – 10.0 |

Sensors are distributed across 10 facility locations including wellheads, separators, compressors, storage tanks, and pump stations — from manufacturers such as Siemens, Emerson, Honeywell, ABB, and Yokogawa.

The pipeline processes over **10,000 sensor readings** spanning 30 days, detects anomalies using three statistical methods, and surfaces all data in an interactive Grafana dashboard.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                     Apache Airflow DAG                        │
│  (Runs daily at 02:00 — CeleryExecutor + Redis)              │
│                                                               │
│  start ──► create_schema ──► generate_data ──► run_etl       │
│         ──► anomaly_detection ──► data_quality_check         │
│         ──► generate_daily_report ──► end                    │
└──────────────────────────┬───────────────────────────────────┘
                           │
         ┌─────────────────▼──────────────────┐
         │         SensorDataGenerator         │
         │  (Faker + NumPy — realistic values, │
         │   daily patterns, 5% anomaly rate)  │
         └─────────────────┬──────────────────┘
                           │ CSV (sensors.csv, readings.csv)
         ┌─────────────────▼──────────────────┐
         │              SensorETL              │
         │  (chunked load → PostgreSQL,        │
         │   data validation, daily aggregates)│
         └─────────────────┬──────────────────┘
                           │
         ┌─────────────────▼──────────────────┐
         │       SensorAnomalyDetector         │
         │  Z-Score │ IQR │ Moving Average     │
         │  (confirmed if ≥ 2 methods agree)   │
         └─────────────────┬──────────────────┘
                           │
         ┌─────────────────▼──────────────────┐
         │   PostgreSQL (TimescaleDB-ready)    │
         │  sensor_schema:                     │
         │  sensors │ readings │ alerts        │
         │  anomaly_log │ daily_aggregates     │
         └─────────────────┬──────────────────┘
                           │
         ┌─────────────────▼──────────────────┐
         │            Grafana                  │
         │  Real-time dashboards via           │
         │  PostgreSQL datasource              │
         └────────────────────────────────────┘
```

---

## Tech Stack

| Category | Technology |
|---|---|
| Language | Python 3.10+ |
| Orchestration | Apache Airflow 2.7.3 (CeleryExecutor) |
| Message Broker | Redis 7 |
| Database | PostgreSQL 15 (TimescaleDB-compatible) |
| Visualization | Grafana 10.2.0 |
| Data Generation | Faker, NumPy, Pandas |
| ETL | SQLAlchemy, psycopg2 |
| Anomaly Detection | NumPy (Z-Score, IQR, Moving Average) |
| Containerization | Docker & Docker Compose |
| DB Admin | PGAdmin 4 |

---

## Project Structure

```
sensor-monitoring-system/
├── dags/
│   ├── first_dag.py                      # Sample/test DAG
│   └── sensor_etl_pipeline.py            # Main production DAG
├── data/
│   └── raw/
│       ├── sensors.csv                   # Generated sensor metadata
│       └── readings.csv                  # Generated readings (10k+ rows)
├── docker/
│   └── docker-compose.yml                # Full stack orchestration
├── docs/
│   └── gaols.md                          # Project goals & milestones
├── grafana/
│   ├── dashboards/
│   │   └── sensor_overview.json          # Pre-built Grafana dashboard
│   └── provisioning/
│       ├── dashboards/dashboards.yml     # Dashboard provisioning config
│       └── datasources/postgres.yml      # PostgreSQL datasource config
├── src/
│   ├── anomaly/
│   │   ├── anomaly_detection.py          # Multi-method anomaly detector
│   │   └── anomaly_log.sql               # anomaly_log table DDL
│   ├── data_generation/
│   │   └── generate_data.py              # Synthetic sensor data generator
│   ├── database/
│   │   ├── init.sql                      # Schema initialization for Docker
│   │   └── schema.sql                    # Full database schema with triggers
│   ├── etl/
│   │   └── etl.py                        # ETL pipeline (CSV → PostgreSQL)
│   └── queries/
│       └── queries.sql                   # 16 analytical SQL queries
└── requirements.txt
```

---

## Features

### 🏭 Realistic Data Generation (`src/data_generation/generate_data.py`)

The `SensorDataGenerator` class produces synthetic but realistic sensor data:

- **Sensor metadata**: name, type, location, manufacturer, model, installation date, calibration due date, min/max thresholds, and active status
- **Reading patterns**: base value within the normal range + sinusoidal daily pattern (readings peak during daytime hours) + Gaussian noise
- **Anomaly injection**: ~5% of readings are artificially shifted ±30% outside normal range to simulate real sensor failures
- **Status classification**: each reading is automatically tagged as `NORMAL`, `LOW_WARNING`, `HIGH_WARNING`, `LOW_ALARM`, or `HIGH_ALARM`
- Outputs two CSV files: `data/raw/sensors.csv` and `data/raw/readings.csv`

### ⚙️ ETL Pipeline (`src/etl/etl.py`)

The `SensorETL` class handles the full ingestion workflow:

- Connects to PostgreSQL via SQLAlchemy with connection pooling (`pool_size=10`, `max_overflow=20`, `pool_pre_ping=True`)
- Loads sensor metadata from CSV with proper date parsing
- Loads readings in **chunks of 2,000 rows** with per-chunk progress logging — suitable for large datasets
- Validates row counts after loading to confirm data integrity
- Creates and upserts the `daily_aggregates` table with per-day averages for temperature, pressure, flow rate, alert count, and anomaly count

### 🔍 Anomaly Detection (`src/anomaly/anomaly_detection.py`)

The `SensorAnomalyDetector` class implements three independent statistical detection methods and combines them for higher confidence:

| Method | Logic | Parameters |
|---|---|---|
| **Z-Score** | Flags readings where `|value − mean| / std > threshold` | `threshold = 3.0` |
| **IQR** | Flags readings outside `[Q1 − 1.5×IQR, Q3 + 1.5×IQR]` | `multiplier = 1.5` |
| **Moving Average** | Flags readings deviating from rolling mean by `> threshold × rolling_std` | `window = 10`, `threshold = 2.5` |

A reading is **confirmed as an anomaly only if flagged by at least 2 of the 3 methods**, reducing false positives. Confirmed anomalies are:

1. Written to `sensor_schema.anomaly_log` with method name, z-score, and value bounds
2. Used to update the `is_anomaly` flag and recalculate `status` in the `readings` table

### 🗄️ Database (`src/database/schema.sql`)

A relational schema with constraints, indexes, views, and triggers under `sensor_schema`:

**Tables:**

| Table | Type | Description |
|---|---|---|
| `sensors` | Dimension | Sensor metadata, thresholds, calibration |
| `readings` | Fact (time-series) | Every sensor reading with status |
| `alerts` | Event log | Auto-generated from abnormal readings |
| `maintenance_logs` | History | Calibration, repair, inspection records |
| `anomaly_log` | Detection log | Statistical anomaly records with method details |
| `daily_aggregates` | Aggregate | Daily summary per sensor type |
| `pipeline_logs` | Audit | Airflow DAG execution history |

**Analytical Views:**

| View | Description |
|---|---|
| `vw_sensor_status` | Per-sensor summary (24h readings, avg/min/max value, alert count) |
| `vw_hourly_aggregates` | Hourly aggregation per sensor for the last 7 days |
| `vw_anomalies_summary` | Daily anomaly counts by sensor type and location |

**Triggers:**

- `trigger_alert_on_reading` — automatically inserts into `alerts` whenever a new reading has a `WARNING` or `ALARM` status
- `trigger_update_sensor_updated_at` — maintains the `updated_at` timestamp on every sensor record update

### 🔄 Airflow DAG (`dags/sensor_etl_pipeline.py`)

DAG: `sensor_monitoring_etl_pipeline` — runs **daily at 02:00 UTC** using **CeleryExecutor** with Redis as the message broker and a dedicated Airflow worker container.

```
start_pipeline
    └─► create_database_schema     (PostgresOperator — idempotent DDL)
            └─► generate_sensor_data    (PythonOperator)
                    └─► run_etl_pipeline         (PythonOperator)
                            └─► run_anomaly_detection    (PythonOperator)
                                    └─► data_quality_check       (PostgresOperator)
                                            └─► generate_daily_report    (PostgresOperator — upsert)
                                                    └─► end_pipeline
```

Configuration: 3 retries with 5-minute retry delay, 30-minute execution timeout per task, failure callback placeholder for Slack notifications.

### 📊 Grafana Dashboard (`grafana/dashboards/sensor_overview.json`)

A pre-built dashboard **automatically provisioned** on container startup via the `grafana/provisioning/` directory — no manual import required. Connects directly to `sensor_db` in PostgreSQL.

---

## Getting Started

### Prerequisites

- [Docker](https://www.docker.com/) and Docker Compose installed
- Minimum **4GB RAM** recommended (CeleryExecutor runs multiple containers simultaneously)

### 1. Clone the Repository

```bash
git clone https://github.com/your-username/sensor-monitoring-system.git
cd sensor-monitoring-system
```

### 2. Start the Full Stack

```bash
cd docker
docker-compose up -d
```

This starts 7 services:

| Service | URL | Credentials |
|---|---|---|
| Airflow Webserver | http://localhost:8080 | `admin` / `admin` |
| Grafana | http://localhost:3000 | `admin` / `admin123` |
| PGAdmin | http://localhost:5050 | `admin@sensor.com` / `admin123` |
| PostgreSQL (sensor_db) | `localhost:5434` | `sensor_admin` / `sensor_password` |
| PostgreSQL (airflow) | internal | `airflow` / `airflow` |
| Redis | internal | — |
| Airflow Worker | internal | — |

### 3. Apply the Database Schema

The schema is initialized automatically via Docker's `init.sql` entrypoint. To apply it manually:

```bash
docker exec -it sensor-postgres psql -U sensor_admin -d sensor_db -f /path/to/src/database/schema.sql
```

Or use PGAdmin at http://localhost:5050.

### 4. Run the Pipeline via Airflow

1. Open http://localhost:8080
2. Find `sensor_monitoring_etl_pipeline` in the DAG list
3. Toggle it **On**
4. Click **Trigger DAG ▶** to run immediately

### 5. Run Locally (without Docker)

```bash
# Install dependencies
pip install -r requirements.txt

# Step 1: Generate synthetic sensor data
python src/data_generation/generate_data.py

# Step 2: Load data into PostgreSQL
python src/etl/etl.py

# Step 3: Run anomaly detection
python src/anomaly/anomaly_detection.py
```

> **Note**: Update the `db_config` dictionary in `etl.py` and `anomaly_detection.py` to point to `localhost` instead of `postgres` when running outside Docker.

---

## Usage

### Generate Data with Custom Parameters

```python
from src.data_generation.generate_data import SensorDataGenerator

generator = SensorDataGenerator(
    num_sensors=20,      # Number of sensors to create
    num_readings=50000   # Number of readings to generate
)

sensors_df = generator.generate_sensors()
readings_df = generator.generate_readings(sensors_df)
generator.save_to_csv(sensors_df, readings_df)
generator.generate_summary_stats(sensors_df, readings_df)
```

### Run Anomaly Detection Against a Custom Time Window

```python
from src.anomaly.anomaly_detection import SensorAnomalyDetector

detector = SensorAnomalyDetector()
detector.connect()

# Load readings from the last 48 hours
df = detector.load_recent_readings(hours=48)

# Run all three methods and confirm with majority vote
confirmed_anomalies = detector.detect_combined_anomalies(df)

# Write confirmed anomalies back to the database
detector.update_anomaly_flags(confirmed_anomalies)

# Print a 7-day anomaly summary by method
detector.create_anomaly_summary()
```

### Use Individual Detection Methods

```python
# Z-Score detection
z_anomalies = detector.detect_z_score_anomalies(df, threshold=3.0)

# IQR detection
iqr_anomalies = detector.detect_iqr_anomalies(df, multiplier=1.5)

# Moving average deviation detection
ma_anomalies = detector.detect_moving_average_anomalies(df, window=10, threshold=2.5)
```

---

## Database Schema

```
sensor_schema
├── sensors               ← Dimension: metadata, thresholds, calibration dates
├── readings              ← Fact: all time-series values with status flags
├── alerts                ← Event: auto-inserted by trigger on WARNING/ALARM readings
├── maintenance_logs      ← History: calibration, repair, inspection records
├── anomaly_log           ← Detection: per-method anomaly records with scores
├── daily_aggregates      ← Summary: daily rollup (temp, pressure, flow, alerts)
└── pipeline_logs         ← Audit: Airflow DAG execution records
```

**Key indexes on `readings`** (optimized for time-series queries):

```sql
idx_readings_timestamp         ON readings(timestamp DESC)
idx_reading_sensor_time        ON readings(sensor_id, timestamp DESC)
idx_reading_status             ON readings(status)
idx_reading_anomaly            ON readings(is_anomaly)
idx_reading_sensor_status      ON readings(sensor_id, status)
```

---

## Analytical Queries

The file `src/queries/queries.sql` contains **16 production-ready analytical queries**:

| # | Query | Description |
|---|---|---|
| Q1 | Active Sensors | All currently active sensors |
| Q2 | Latest Readings | Most recent 10 readings with sensor context |
| Q3 | Temperature Stats (24h) | Avg/min/max per sensor |
| Q4 | Pressure by Hour (7d) | Hourly max/min pressure trend |
| Q5 | Flow Rate by Location | Aggregated stats with standard deviation |
| Q6 | Alert Summary by Type | Warning/alarm counts with alert rate percentage |
| Q7 | Anomaly Detection Results | Anomalies grouped by date, type, location |
| Q8 | Unacknowledged Alarms | Open alerts from the last 24 hours with age |
| Q9 | Hourly Temperature Trend | 24-hour time series |
| Q10 | Daily Summary (7d) | Dashboard-ready daily rollup |
| Q11 | Export for Analysis | Full 30-day reading export |
| Q12 | Daily Aggregates Export | Aggregate table snapshot |
| Q13 | Data Gap Detection | Sensors with gaps > 5 minutes |
| Q14 | Calibration Status | Sensors flagged OVERDUE or DUE_SOON |
| Q15 | Reading Frequency | Readings per hour per sensor |
| Q16 | System Health Overview | Global health metrics (UNION ALL dashboard query) |

---

## Grafana Dashboard

The Grafana dashboard is **automatically provisioned** on startup — no manual import needed.

- **Datasource config**: `grafana/provisioning/datasources/postgres.yml` → connects to `sensor_db`
- **Dashboard config**: `grafana/provisioning/dashboards/dashboards.yml` → loads `sensor_overview.json`

Access at **http://localhost:3000** with credentials `admin` / `admin123`.

---

## License

This project was developed as part of a data engineering portfolio focused on industrial IoT and real-time monitoring systems.
