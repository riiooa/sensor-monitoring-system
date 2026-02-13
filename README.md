# 🛢️ Sensor Monitoring System – Oil & Gas ETL Pipeline

A comprehensive data engineering project simulating an oil & gas sensor monitoring system with a complete ETL pipeline, orchestration, and real-time visualization.



## 🎯 Project Overview

This project implements a robust, end-to-end sensor data monitoring system for the oil & gas industry. It demonstrates the ability to manage the entire data lifecycle, from data generation to automated processing and visualization.

- ✅ **Realistic Sensor Data Simulation**: Generates synthetic data for temperature, pressure, flow rate, and vibration.
- ✅ **Optimized Database Schema**: PostgreSQL database structured for time-series data efficiency.
- ✅ **Automated ETL Pipeline**: Python-based ETL pipeline managed by Apache Airflow.
- ✅ **Anomaly Detection**: Automated detection of sensor failures or abnormal readings.
- ✅ **Real-time Visualization**: Interactive Grafana dashboards for system monitoring.
- ✅ **Dockerized Infrastructure**: Fully containerized environment for easy deployment and portability.

---

## 📊 Features & Milestones

### ✅ Phase 1: Foundation (Data Modeling & ETL)
- **Database Engineering**: Designed and implemented an optimized PostgreSQL schema with appropriate indexing for rapid queries.
- **Data Generation**: Developed Python scripts using `Faker` to generate realistic sensor data.
- **ETL Implementation**: Built a robust Python ETL pipeline to ingest, clean, and transform raw data.
- **Analytics**: Developed 16+ analytical SQL queries for profiling and monitoring system health.

### 🚀 Phase 2: Orchestration & Visualization (Automation)
- **Data Orchestration**: Implemented **Apache Airflow** to automate the scheduling, execution, and monitoring of ETL DAGs.
- **Real-time Monitoring**: Built interactive **Grafana** dashboards connected directly to the PostgreSQL data source for real-time analysis.
- **Advanced Data Processing**: Integrated Python-based anomaly detection algorithms directly into the ETL process.
- **Containerization**: Optimized `docker-compose.yml` to manage the entire stack (Postgres, Airflow, Redis, Grafana).

---

## 🏗️ Architecture

| Layer | Component | Description |
|------|-----------|-----------|
| **Data Source** | `Faker` Library | Simulates real-time sensor data generation. |
| **Orchestration** | **Apache Airflow** | Schedules and manages ETL DAGs and tasks. |
| **Ingestion (ETL)** | Python | Cleans, transforms, and loads data into Postgres. |
| **Storage** | **PostgreSQL** | TimescaleDB for time-series optimized storage. |
| **Visualization** | **Grafana** | Real-time interactive dashboards for anomaly monitoring. |

---

## 🛠️ Tech Stack
- **Python**: Data generation, ETL scripting, Anomaly detection.
- **Apache Airflow**: Workflow orchestration.
- **PostgreSQL**: Relational database storage.
- **Grafana**: Dashboard visualization.
- **Docker & Docker Compose**: Containerization.