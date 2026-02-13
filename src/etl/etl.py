""" 
ETL pipeline for sensor monitoring system
loads csv data into postgreSQL database
"""

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
import sys
from pathlib import Path
import logging
from datetime import datetime

# Setup logging - PERBAIKAN: asctime
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('etl.log'),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)

class SensorETL:
    def __init__(self):
        """Initialization ETL with database connection"""
        self.db_config = {
            'host' : 'postgres',
            'port' : '5432',
            'database' : 'sensor_db',
            'user' : 'sensor_admin',
            'password' : 'sensor_password'
        }

        self.connection_string = (
            f"postgresql+psycopg2://{self.db_config['user']}:"
            f"{self.db_config['password']}@{self.db_config['host']}:"
            f"{self.db_config['port']}/{self.db_config['database']}"
        )

        self.data_dir = Path('/opt/airflow/data/raw')

    def create_engine(self):
        """Create SQLAlchemy engine"""
        try:
            engine = create_engine(
                self.connection_string,
                pool_size=10,
                max_overflow=20,
                pool_pre_ping=True,
                echo=False
            )
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            logger.info("Database Connection established")
            return engine
        except Exception as e:
            logger.error(f"Database connection failed: {e}")
            raise

    def load_sensors_data(self, engine):
        """Load sensors data from CSV to database"""
        sensors_path = self.data_dir / 'sensors.csv'
        if not sensors_path.exists():
            logger.error(f"Sensors file not found: {sensors_path}")
            return False
        
        try:
            logger.info("Loading sensors data...")
            df_sensors = pd.read_csv(sensors_path)
            df_sensors['installation_date'] = pd.to_datetime(df_sensors['installation_date']).dt.date
            df_sensors['calibration_due'] = pd.to_datetime(df_sensors['calibration_due']).dt.date

            # Menggunakan connection untuk commit manual di SQLAlchemy 2.0
            with engine.begin() as conn:
                df_sensors.to_sql(
                    'sensors', conn, schema='sensor_schema',
                    if_exists='append', index=False, method='multi'
                )
            logger.info(f"Loaded {len(df_sensors)} sensors to database")
            return True
        except Exception as e:
            logger.error(f"Failed to load sensors data: {e}")
            return False
        
    def load_readings_data(self, engine):
        """Load readings data from CSV to database"""
        readings_path = self.data_dir / 'readings.csv'
        if not readings_path.exists():
            logger.error(f"Readings file not found: {readings_path}")
            return False
        
        try:
            logger.info("Loading readings data...")
            chunk_size = 2000
            
            # Hitung total baris untuk progress
            with open(readings_path, 'r') as f:
                total_rows = sum(1 for _ in f) - 1

            for chunk_idx, chunk in enumerate(pd.read_csv(readings_path, chunksize=chunk_size)):
                chunk['timestamp'] = pd.to_datetime(chunk['timestamp'])
                chunk['created_at'] = pd.to_datetime(chunk['created_at'])

                with engine.begin() as conn:
                    chunk.to_sql(
                        'readings', conn, schema='sensor_schema',
                        if_exists='append', index=False
                    )

                loaded_row = min((chunk_idx + 1) * chunk_size, total_rows)
                progress = (loaded_row / total_rows) * 100
                logger.info(f"   Progress: {loaded_row:,}/{total_rows:,} rows ({progress:.1f}%)")

            return True
        except Exception as e:
            logger.error(f"Failed to load readings data: {e}")
            return False
        
    def validate_data_quality(self, engine):
        """Validate data quality after loading"""
        try:
            logger.info("Validating data quality...")
            with engine.connect() as conn:
                sensors_count = conn.execute(text("SELECT COUNT(*) FROM sensor_schema.sensors")).scalar()
                readings_count = conn.execute(text("SELECT COUNT(*) FROM sensor_schema.readings")).scalar()
                
                logger.info(f"Validation Result:")
                logger.info(f"  • Sensors loaded: {sensors_count}")
                logger.info(f"  • Readings loaded: {readings_count}")
                return True
        except Exception as e:
            logger.error(f"Data validation failed: {e}")
            return False
        
    def create_aggregates(self, engine):
        """create aggregate tables for reporting"""
        try:
            logger.info("Creating aggregate views...")
            with engine.begin() as conn:
                # Buat tabel aggregate
                conn.execute(text("""
                    CREATE TABLE IF NOT EXISTS sensor_schema.daily_aggregates (
                        aggregate_date DATE PRIMARY KEY,
                        total_readings INT,
                        avg_temperature DECIMAL (10, 3),
                        avg_pressure DECIMAL (10, 3),
                        avg_flow_rate DECIMAL (10, 3),
                        alert_count INT,
                        anomaly_count INT,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                """))

                # Populate data - PERBAIKAN: EXCLUDED
                conn.execute(text("""
                    INSERT INTO sensor_schema.daily_aggregates
                    SELECT
                        DATE(timestamp) as aggregate_date,
                        COUNT(*) as total_readings,
                        AVG(CASE WHEN s.sensor_type = 'temperature' THEN r.value END) as avg_temperature,
                        AVG(CASE WHEN s.sensor_type = 'pressure' THEN r.value END) as avg_pressure, 
                        AVG(CASE WHEN s.sensor_type = 'flow_rate' THEN r.value END) as avg_flow_rate,
                        SUM(CASE WHEN r.status != 'NORMAL' THEN 1 ELSE 0 END) as alert_count,
                        SUM(CASE WHEN r.is_anomaly THEN 1 ELSE 0 END) as anomaly_count,
                        CURRENT_TIMESTAMP as created_at
                    FROM sensor_schema.readings r
                    JOIN sensor_schema.sensors s ON r.sensor_id = s.sensor_id
                    GROUP BY DATE(timestamp)
                    ON CONFLICT (aggregate_date) DO UPDATE SET
                        total_readings = EXCLUDED.total_readings,
                        avg_temperature = EXCLUDED.avg_temperature,
                        avg_pressure = EXCLUDED.avg_pressure,
                        avg_flow_rate = EXCLUDED.avg_flow_rate,
                        alert_count = EXCLUDED.alert_count,
                        anomaly_count = EXCLUDED.anomaly_count,
                        created_at = EXCLUDED.created_at
                """))
            logger.info("Created Daily Aggregates")
            return True
        except Exception as e:
            logger.error(f"Failed to create aggregates: {e}")
            return False

    def run(self):
        start_time = datetime.now()
        logger.info("="*50)
        logger.info("STARTING SENSOR ETL PIPELINE")
        logger.info("="*50)

        try:
            engine = self.create_engine()
            if not self.load_sensors_data(engine): raise Exception("Failed sensors")
            if not self.load_readings_data(engine): raise Exception("Failed readings")
            self.validate_data_quality(engine)
            self.create_aggregates(engine)

            duration = (datetime.now() - start_time).total_seconds()
            logger.info(f"ETL COMPLETED SUCCESSFULLY in {duration:.2f}s")
            return True
        except Exception as e:
            logger.error(f"ETL PIPELINE FAILED: {e}")
            return False

if __name__ == "__main__":
    SensorETL().run()