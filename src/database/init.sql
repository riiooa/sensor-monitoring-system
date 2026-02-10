-- initial setup script that runs when PostgreSQL container starts
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Create schema if not exists
CREATE SCHEMA IF NOT EXISTS sensor_schema;
SET search_path TO sensor_schema;