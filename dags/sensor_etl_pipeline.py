from datetime import datetime, timedelta
from doctest import Example
import re
from venv import create
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import sys
import os

# Add src to path for imports
sys.path.insert(0, '/opt/airflow/src')

default_args = {
    'owner': 'sensor_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 2, 13),
    'email': ['admin@sensor.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes= 30),
}

def run_data_generation():
    """Run sensor data generation script"""
    import subprocess
    import sys

    try:
        # Run the data generation script
        result = subprocess.run(
            [sys.executable, "/opt/airflow/src/data_generation/generate_data.py"],
            capture_output=True,
            text=True,
            cwd="/opt/airflow"
        )

        if result.returncode == 0:
            print("Data Generation completed successfully")
            print(result.stdout)
        else:
            print("Data Generation Failed")
            print(result.stderr)
            raise Exception(f"Data Generation Failed: {result.stderr}")


    except Exception as e:
        print(f"Error in data generation: {e}")
        raise

def run_etl_pipeline():
    """Run ETL pipeline"""
    import subprocess
    import sys 

    try:
        # Run the ETL script
        result = subprocess.run(
            [sys.executable, "/opt/airflow/src/etl/etl.py"],
            capture_output=True,
            text=True,
            cwd="/opt/airflow"
        )

        if result.returncode == 0:
            print("ETL Pipeline completed successfully")
            print(result.stdout)
        else:
            print("ETL pipeline failed")
            print(result.stderr)
            raise Exception(f"ETL pipeline failed: {result.stderr}")
        
    except Exception as e:
        print(f"Error in ETL pipeline: {e}")
        raise

def run_anomaly_detection():
    """Run anomaly detection"""
    import subprocess
    import sys

    try:
        # Run anamaly detection
        result = subprocess.run(
            [sys.executable, "/opt/airflow/src/anomaly/anomaly_detection.py"],
            capture_output=True,
            text=True,
            cwd="/opt/airflow"
        )

        if result.returncode == 0:
            print("Anomaly detection completed successfully")
            print(result.stdout)

        else:
            print("Anomaly detection failed")
            print(result.stdout)
            raise Exception(f"Anomaly detection failed: {result.stderr}")
        
    except Exception as e:
        print(f"Error in anomaly detection: {e}")
        raise

def send_slack_notification(context):
    """Send notification on failure"""
    # This is a placeholder for slack notification
    # In production, implement actual slack webhook
    print(f"Task {context['task_instance'].task_id} failed!")
    print(f"Error: {context['exception']}")
    return 'notification sent'

with DAG(
    'sensor_monitoring_etl_pipeline',
    default_args=default_args,
    description='Complete ETL pipeline for sensor monitoring system',
    schedule_interval='0 2 * * *', # Run daily at 2 AM
    catchup=False,
    max_active_runs=1,
    tags=['sensor', 'etl', 'menitoring', 'oil-gas'],
) as dag:
    
    start = DummyOperator(task_id='start_pipeline')

    # Data generation task
    generate_data = PythonOperator(
        task_id='generate_sensor_data',
        python_callable=run_data_generation,
        on_failure_callback=send_slack_notification,
    )

    # Create database schema (if not exists)
    create_schema = PostgresOperator(
        task_id='create_database_schema',
        postgres_conn_id='sensor_postgres',
        sql='''
            SET search_path TO sensor_schema;

            -- Create sensors table if not exists
            CREATE TABLE IF NOT EXISTS sensors (
                sensor_id SERIAL PRIMARY KEY,
                sensor_name VARCHAR (100) NOT NULL UNIQUE,
                sensor_type VARCHAR (50) NOT NULL,
                location VARCHAR (100) NOT NULL,
                unit VARCHAR (20) NOT NULL,
                manufacturer VARCHAR (100),
                model VARCHAR (50), 
                installation_date DATE NOT NULL,
                calibration_due DATE,
                min_threshold DECIMAL (10, 3) NOT NULL,
                max_threshold DECIMAL (10, 3) NOT NULL,
                is_active BOOLEAN DEFAULT TRUE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            -- Create readings table if not exists
            CREATE TABLE IF NOT EXISTS readings (
                reading_id BIGSERIAL PRIMARY KEY,
                sensor_id INT NOT NULL,
                timestamp TIMESTAMPTZ NOT NULL,
                value DECIMAL (10, 3) NOT NULL,
                unit VARCHAR (20) NOT NULL,
                status VARCHAR (20) NOT NULL,
                is_anomaly BOOLEAN DEFAULT FALSE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT fk_reading_sensor
                    FOREIGN KEY (sensor_id) REFERENCES sensors(sensor_id)
            );

            CREATE TABLE IF NOT EXISTS anomaly_log (
                log_id SERIAL PRIMARY KEY,
                reading_id BIGINT NOT NULL,
                sensor_id INT NOT NULL,
                timestamp TIMESTAMPTZ NOT NULL,
                value DECIMAL(10,3) NOT NULL,
                z_score DECIMAL(10,3),
                method VARCHAR(50) NOT NULL,
                parameters JSONB,
                detected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                
                CONSTRAINT fk_anomaly_reading 
                    FOREIGN KEY (reading_id) REFERENCES readings(reading_id),
                CONSTRAINT fk_anomaly_sensor 
                    FOREIGN KEY (sensor_id) REFERENCES sensors(sensor_id)
            );

            -- 4. Create index for faster queries (QUERY BARU ANDA DI SINI)
            CREATE INDEX IF NOT EXISTS idx_anomaly_log_detected_at ON anomaly_log(detected_at DESC);
            CREATE INDEX IF NOT EXISTS idx_anomaly_log_method ON anomaly_log(method);
            CREATE INDEX IF NOT EXISTS idx_anomaly_log_sensor ON anomaly_log(sensor_id);

            CREATE TABLE IF NOT EXISTS daily_aggregates (
                aggregate_date DATE PRIMARY KEY,
                total_readings INT,
                avg_temperature DECIMAL(10,3),
                avg_pressure DECIMAL(10,3),
                avg_flow_rate DECIMAL(10,3),
                alert_count INT,
                anomaly_count INT,
                created_at TIMESTAMP,
                updated_at TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS pipeline_logs (
                log_id SERIAL PRIMARY KEY,
                pipeline_name VARCHAR(100),
                status VARCHAR(20),
                records_processed INT,
                execution_time TIMESTAMP
            );
            ''',
    )

    # Run ETL pipeline
    run_etl = PythonOperator(
        task_id='run_etl_pipeline',
        python_callable=run_etl_pipeline,
        on_failure_callback=send_slack_notification,
    )


    # Run anomaly detection
    detection_anomalies = PythonOperator(
        task_id='run_anomaly_detection',
        python_callable=run_anomaly_detection,
        on_failure_callback=send_slack_notification,
    )


    # Data quality check
    data_quality_check = PostgresOperator(
        task_id='data_quality_check',
        postgres_conn_id='sensor_postgres',
        sql='''
            SET search_path TO sensor_schema;

            -- Check for data quality issues
            SELECT
                'Data Quality Check'  as check_type,
                COUNT(*) as total_readings,
                SUM(CASE WHEN value IS NULL THEN 1 ELSE 0 END) as null_value,
                SUM(CASE WHEN timestamp IS NULL THEN 1 ELSE 0 END) as null_timestamps,
                SUM(CASE WHEN status NOT IN ('NORMAL', 'LOW_WARNING', 'HIGH_WARNING', 'LOW_ALARM', 'HIGH_ALARM') THEN 1 ELSE 0 END) as invalid_status,
                SUM(CASE WHEN sensor_id NOT IN (SELECT sensor_id FROM sensors) THEN 1 ELSE 0 END ) as orphan_readings
            FROM readings
            WHERE timestamp >= CURRENT_DATE - INTERVAL '1 day';
        ''',
    )


    # Generate daily report
# Generate daily report
    generate_daily_report = PostgresOperator(
        task_id='generate_daily_report',
        postgres_conn_id='sensor_postgres',
        sql='''
            SET search_path TO sensor_schema;
            
            -- 1. Create or update daily aggregates
            INSERT INTO daily_aggregates (
                aggregate_date, total_readings, avg_temperature, 
                avg_pressure, avg_flow_rate, alert_count, 
                anomaly_count, created_at, updated_at
            )
            SELECT
                CURRENT_DATE,
                COUNT(*),
                AVG(CASE WHEN s.sensor_type = 'temperature' THEN r.value END),
                AVG(CASE WHEN s.sensor_type = 'pressure' THEN r.value END),
                AVG(CASE WHEN s.sensor_type = 'flow_rate' THEN r.value END),
                SUM(CASE WHEN r.status != 'NORMAL' THEN 1 ELSE 0 END),
                SUM(CASE WHEN r.is_anomaly THEN 1 ELSE 0 END),
                CURRENT_TIMESTAMP,
                CURRENT_TIMESTAMP
            FROM readings r
            JOIN sensors s ON r.sensor_id = s.sensor_id
            WHERE DATE(r.timestamp) = CURRENT_DATE
            GROUP BY CURRENT_DATE
            ON CONFLICT (aggregate_date) DO UPDATE SET
                total_readings = EXCLUDED.total_readings,
                avg_temperature = EXCLUDED.avg_temperature,
                avg_pressure = EXCLUDED.avg_pressure,
                avg_flow_rate = EXCLUDED.avg_flow_rate,
                alert_count = EXCLUDED.alert_count,
                anomaly_count = EXCLUDED.anomaly_count,
                updated_at = CURRENT_TIMESTAMP;

            -- 2. Log pipeline execution
           INSERT INTO pipeline_logs (pipeline_name, status, records_processed, execution_time)
            VALUES ('sensor_etl_pipeline', 'SUCCESS', 
                    (SELECT COUNT(*) FROM readings WHERE DATE(timestamp) = CURRENT_DATE), 
                    CURRENT_TIMESTAMP);
        ''',
    
    )
    end = DummyOperator(task_id='end_pipeline')

    # Define workflow
    start >> create_schema >> generate_data >> run_etl >> detection_anomalies >> data_quality_check >> generate_daily_report >> end