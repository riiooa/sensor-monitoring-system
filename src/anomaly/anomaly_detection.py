from codecs import ignore_errors
from os import read
from venv import create, logger
import pandas as pd
import numpy as np
from sqlalchemy import create_engine, text
import warnings
from datetime import date, datetime, timedelta
import logging
# from scipy import stats
import sys
from pathlib import Path

# setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('anomaly_detection.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

class SensorAnomalyDetector:
    def __init__(self):
        """Initialize anomaly detector with database connection"""
        self.db_config = {
            'host':'postgres',
            'port':'5432',
            'database':'sensor_db',
            'user':'sensor_admin',
            'password':'sensor_password'
        }

        self.connection_string = (
            f"postgresql+psycopg2://{self.db_config['user']}:"
            f"{self.db_config['password']}@{self.db_config['host']}:"
            f"{self.db_config['port']}/{self.db_config['database']}"
        )

        self.engine = None

    def connect(self):
        """Connect to database"""
        try:
            self.engine = create_engine(self.connection_string)
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            logger.info("Connected to Database")
            return True
        except Exception as e:
            logger.error("Database Connection Failed: {e}")
            return False
    
    def load_recent_readings(self, hours=24):
        """Load recent sensor readings for analysis"""
        try:
            query = f"""
                SELECT
                    r.reading_id,
                    r.sensor_id,
                    r.timestamp,
                    r.value,
                    r.unit,
                    r.status,
                    s.sensor_type,
                    s.location,
                    s.min_threshold,
                    s.max_threshold
                FROM sensor_schema.readings r
                JOIN sensor_schema.sensors s ON r.sensor_id = s.sensor_id
                WHERE r.timestamp >= NOW() - INTERVAL '{hours} hours'
                ORDER BY r.sensor_id, r.timestamp
            """

            df = pd.read_sql(query, self.engine)
            logger.info(f"Loaded {len(df):,} readings from last {hours} hours")
            return df
        
        except Exception as e:
            logger.error(f"Failed to load readings: {e}")
            return None
        
    def detect_z_score_anomalies(self, df, threshold=3.0):
        """Detect anomalies using Z-score method"""
        anomalies = []

        for sensor_id in df['sensor_id'].unique():
            sensor_data = df[df['sensor_id'] == sensor_id].copy()


            if len(sensor_data) < 10: # Need enough data for statistical analitics
                continue

            values = sensor_data['value'].values

            #Calculate Z-scores
            mean = np.mean(values)
            std = np.std(values)

            if std == 0:    # No varian in data
                continue

            z_score = np.abs((values - mean) / std)

            # Find anomaies
            anomaly_indices = np.where(z_score > threshold)[0]

            for idx in anomaly_indices:
                reading = sensor_data.iloc[idx]
                anomalies.append({
                    'reading_id': int(reading['reading_id']),
                    'sensor_id': int(reading['sensor_id']),
                    'timestamp': reading['timestamp'],
                    'value': float(reading['value']),
                    'z_score': float(z_score[idx]),
                    'method': 'z_score',
                    'threshold': threshold,
                    'detected_at': datetime.now()
                })

        logger.info(f"Z-Score detection found {len(anomalies)} anomalies")
        return pd.DataFrame(anomalies)
    
    def detect_iqr_anomalies(self, df, multiplier=1.5):
        """Detect anomalies using Interquartile Range (IQR) method"""
        anomalies = []

        for sensor_id in df['sensor_id'].unique():
            sensor_data = df[df['sensor_id'] == sensor_id ].copy()

            if len(sensor_data) < 10:
                continue

            values = sensor_data['value'].values

            # Calculate IQR
            q1 = np.percentile(values, 25)
            q3 = np.percentile(values, 75)
            iqr = q3 - q1

            if iqr == 0:
                continue

            # Calculate bounds
            lower_bound = q1 - multiplier * iqr
            upper_bound = q3 + multiplier * iqr

            # Find anomalies
            anomaly_indices = np.where((values < lower_bound) | (values > upper_bound))[0]

            for idx in anomaly_indices:
                reading = sensor_data.iloc[idx]
                anomalies.append({
                    'reading_id' : int(reading['reading_id']),
                    'sensor_id' : int(reading['sensor_id']),
                    'timestamp' : reading['timestamp'],
                    'value': float(reading['value']),
                    'lower_bound': float(lower_bound),
                    'upper_bound': float(upper_bound),
                    'method': 'iqr',
                    'multiplier': multiplier,
                    'detected_at': datetime.now()
                })

        logger.info(f"IQR detection found {len(anomalies)} anomalies")
        return pd.DataFrame(anomalies)
    

    def detect_moving_average_anomalies(self, df, window=10, threshold=2.0):
        """Detect anomalies using moving average method"""
        anomalies = []

        for sensor_id in df['sensor_id'].unique():
            sensor_data = df[df['sensor_id'] == sensor_id].copy()

            if len(sensor_data) < window * 2: # Need enough data for moving average
                continue


            # Sort by timestamp
            sensor_data = sensor_data.sort_values('timestamp')
            values = sensor_data['value'].values

            # Calculate moving average and standard deviation
            moving_avg = pd.Series(values).rolling(window=window, center=True).mean()
            moving_std = pd.Series(values).rolling(window=window, center=True).std()

            # Find anomalies (values outsite moving_avg ± threshold * moving_std)
            for i in range(len(values)):
                if i < window or i >= len(values) - window:
                    continue

                if moving_std.iloc[i] == 0:
                    continue

                z_score = abs(values[i] - moving_avg.iloc[i]) / moving_std.iloc[i]

                if z_score > threshold:
                    reading = sensor_data.iloc[i]
                    anomalies.append({
                        'reading_id': int(reading['reading_id']),
                        'sensor_id': int(reading['sensor_id']),
                        'timestamp': reading['timestamp'],
                        'value': float(reading['value']),
                        'moving_avg': float(moving_avg.iloc[i]),
                        'moving_std': float(moving_std.iloc[i]),
                        'z_score': float(z_score),
                        'method': 'moving_average',
                        'window': window,
                        'threshold': threshold,
                        'detected_at':  datetime.now()
                    })

        logger.info(f"Moving average detection found {len(anomalies)} anomalies")
        return pd.DataFrame(anomalies)
    
    def detect_combined_anomalies(self, df):
        """Combine multiple detection methods for better accuracy"""
        # Run all detection methods
        z_score_anomalies = self.detect_z_score_anomalies(df, threshold=3.0)
        iqr_anomalies = self.detect_iqr_anomalies(df, multiplier=1.5)
        moving_avg_anomalies = self.detect_moving_average_anomalies(df, window=10, threshold=2.5)


        # Combine results
        all_combine = pd.concat([
            z_score_anomalies,
            iqr_anomalies,
            moving_avg_anomalies
        ], ignore_index=True )

        # Group by reading_id and count methods that detected it
        anomaly_counts = all_combine.groupby('reading_id').size()
        
        # Consider anomaly if detected by at least 2 methods
        confirmed_anomalies = anomaly_counts[anomaly_counts >= 2].index.tolist()
        
        # Get details of confirmed anomalies
        confirmed_details = all_combine[
            all_combine['reading_id'].isin(confirmed_anomalies)
        ].drop_duplicates('reading_id')
        
        logger.info(f"Combined detection confirmed {len(confirmed_details)} anomalies")
        return confirmed_details
    
    def update_anomaly_flags(self, anomalies_df):
        """Update anomaly flags in database"""
        if anomalies_df.empty:
            logger.info("No anomalies to update")
            return 0
        
        try:
            with self.engine.connect() as conn:
                # Update readings table
                for _, row in anomalies_df.iterrows():
                    update_query = text("""
                        UPDATE sensor_schema.readings 
                        SET is_anomaly = TRUE,
                            status = CASE 
                                WHEN value < (SELECT min_threshold FROM sensor_schema.sensors WHERE sensor_id = :sensor_id) THEN 'LOW_ALARM'
                                WHEN value > (SELECT max_threshold FROM sensor_schema.sensors WHERE sensor_id = :sensor_id) THEN 'HIGH_ALARM'
                                ELSE status
                            END
                        WHERE reading_id = :reading_id
                    """)
                    
                    conn.execute(update_query, {
                        'reading_id': int(row['reading_id']),
                        'sensor_id': int(row['sensor_id'])
                    })
                
                # Insert into anomaly log
                anomalies_df.to_sql(
                    'anomaly_log',
                    self.engine,
                    schema='sensor_schema',
                    if_exists='append',
                    index=False
                )
                
                conn.commit()
                
            logger.info(f"Updated {len(anomalies_df)} anomaly flags in database")
            return len(anomalies_df)
            
        except Exception as e:
            logger.error(f"Failed to update anomaly flags: {e}")
            return 0
    
    def create_anomaly_summary(self):
        """Create summary of detected anomalies"""
        try:
            query = """
                SELECT 
                    DATE(detected_at) as detection_date,
                    method,
                    COUNT(*) as anomaly_count,
                    AVG(z_score) as avg_z_score,
                    MIN(value) as min_value,
                    MAX(value) as max_value
                FROM sensor_schema.anomaly_log
                WHERE detected_at >= NOW() - INTERVAL '7 days'
                GROUP BY DATE(detected_at), method
                ORDER BY detection_date DESC, method
            """
            
            summary_df = pd.read_sql(query, self.engine)
            
            logger.info("Anomaly Summary:")
            logger.info(f" Total anomalies (7 days): {summary_df['anomaly_count'].sum()}")
            
            for method in summary_df['method'].unique():
                method_data = summary_df[summary_df['method'] == method]
                total = method_data['anomaly_count'].sum()
                logger.info(f"  • {method}: {total} anomalies")
            
            return summary_df
            
        except Exception as e:
            logger.error(f"❌ Failed to create anomaly summary: {e}")
            return None
    
    def run_detection(self):
        """Run complete anomaly detection pipeline"""
        start_time = datetime.now()
        logger.info("="*50)
        logger.info("STARTING ANOMALY DETECTION PIPELINE")
        logger.info("="*50)
        
        try:
            # Step 1: Connect to database
            if not self.connect():
                raise Exception("Failed to connect to database")
            
            # Step 2: Load recent data
            df = self.load_recent_readings(hours=48)
            if df is None or df.empty:
                logger.warning("No data available for anomaly detection")
                return False
            
            # Step 3: Run combined anomaly detection
            logger.info("Running anomaly detection algorithms...")
            anomalies = self.detect_combined_anomalies(df)
            
            # Step 4: Update database
            if not anomalies.empty:
                updated_count = self.update_anomaly_flags(anomalies)
                logger.info(f"Updated {updated_count} anomalies in database")
            else:
                logger.info("No anomalies detected")
            
            # Step 5: Create summary
            summary = self.create_anomaly_summary()
            
            # Calculate execution time
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()
            
            logger.info("="*50)
            logger.info(f"ANOMALY DETECTION COMPLETED")
            logger.info(f"Execution time: {duration:.2f} seconds")
            logger.info(f"Data analyzed: {len(df):,} readings")
            logger.info(f"Anomalies detected: {len(anomalies)}")
            logger.info("="*50)
            
            return True
            
        except Exception as e:
            logger.error("="*50)
            logger.error(f"ANOMALY DETECTION FAILED: {e}")
            logger.error("="*50)
            return False

def main():
    """Main entry point"""
    detector = SensorAnomalyDetector()
    success = detector.run_detection()
    
    if success:
        print("\n Anomaly detection completed successfully!")
        print("\n Check anomaly_detection.log for details")
        print("\n Anomalies are now flagged in the database")
    else:
        print("\n Anomaly detection failed. Check logs for details.")
        sys.exit(1)

if __name__ == "__main__":
    main()
