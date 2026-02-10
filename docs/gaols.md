# SENSOR MONITORING SYSTEM - PROJECT GOALS

## Project Overview
Build a basic ETL pipeline for oil & gas sensor data monitoring with:
- Data ingestion from simulated sensors
- PostgreSQL database storage
- Basic Analytic and Visualization
- Automated pipeline with Airflow (Day 2)
  
## Objevtives

### Technical Goals:
1. Set up Dockerized Postgresql + DBaver
2. Generated realistic sensor data (temperature, pressure, flow rate)
3. Design Optimized database schema for time-series data
4. Built Python ETL pipeline (CSV -> PostgreSQL)
5. Implement basic SQL analytics queries
6. Set up Git repository with clean structur
   
### Learning Goals:
1. Master Docker for database management
2. Practice python for data generation and ETL
3. Understand time-series database design
4. Lear Git workflow for data engineering projects
5. Prepare for Day 2 (Airflow & Visualization)

## Succes Matrics:
- PostgreSQL container running succesfully
- 10.000+ sensor readings generated
- ETL pipeline loading data in < 10 seconds
- SQL queries returning correct aggregations
- Clean, documented Github repository

## Milestone
### Day 1: Fundation
- Environment setup
- Data generation
- ETL pipeline
- Basics analytics
  
### Day 2: Enhancment
- Airflow orchestration
- Grafana visualization
- Anomaly Detection
- Production deployment
  
## Tech Stack
- Docker + Docker compose
- PostgreSQL 15
- Python 3.10+ (pandas, SQLAlchemy, Faker)
- Git & Github
- Linux Ubuntu WSL