"""
Sensor Data Generation Script
"""

from ast import pattern
from operator import index, is_
from tkinter.messagebox import RETRY
import pandas as pd
import numpy as np
from faker import Faker
from datetime import datetime, timedelta
import random
from pathlib import Path
import csv

class SensorDataGenerator:
    def __init__(self, num_sensors=10, num_readings=10000):
        self.faker = Faker()
        self.num_sensors = num_sensors
        self.num_readings = num_readings

        # Sensor configurations for oil & gas industry
        self.sensor_types = ['temperature, ' 'pressure', 'flow_rate', 'vibration', 'level']
        self.units = {
            'temperature': '°C',
            'pressure': 'psi',
            'flow_rate': 'm³/h',
            'vibration': 'mm/s',
            'level': 'm'
        }

        # Normal operation ranges (industry standarts)
        self.normal_range = {
            'temperature' : (20.0, 120.0),
            'pressure' : (50.0, 300.0),
            'flow_rate' : (10.0, 100.0),
            'vibration' : (0.1, 2.0),
            'level' : (1.0, 10.0)
        }


        # Location in an oil facility
        self.locations = [
            'Wellhead = A', 'Wellhead = B', 'Separator', 'Compressor',
            'Storage-Tank-1', 'Storage-Tank-2', 'Pipeline-Inlet',
            'Pipeline Outlet', 'Control-Room', 'Pump-Station'
        ]

    def generate_sensors(self):
        """Generate sensor metedata"""
        sensors = []

        for i in range(1, self.num_sensors + 1):
            sensor_type = random.choice(self.sensor_types)
            location = random.choice(self.locations)

            sensor = {
                'sensor_id' : i,
                'sensor_name' : f'SEN-{location}-{sensor_type[:3].upper()}-{i:03d}',
                'sensor_type' : sensor_type,
                'location' : location,
                'unit' : self.units[sensor_type],
                'manufacturer' : random.choice(['Siemens', 'Emerson', 'Honeywell', 'ABB', 'Yokogawa']),
                'model' : f'MDD-{random.randint(100, 999)}',
                'installation_date' : self.faker.date_between(start_date='-5', end_date='-1y'),
                'calibration_due' : self.faker.date_between(start_date='today', end_date='+1y'),
                'min_threshold' : self.normal_range[sensor_type][0],
                'max_threshold' : self.normal_range[sensor_type][1],
                'is_active': random.choices([True, False], weights=[0.9, 0.1])[0]
            }

            sensors.append(sensor)
        
        return pd.DataFrame(sensors)
    
    def generate_readings(self, sensor_df):
        """Generate sensor readings with realistic patterns"""
        readings = []

        print(f"Generating {self.num_readings:,} sensor readings")

        # Generate timestamps (last 30 days, every 5 minutes on everage)
        end_time = datetime.now()
        start_time = end_time - timedelta(days=30)

        timestamps = pd.date_range(
            start=start_time,
            end=end_time,
            periods=self.num_readings
        )

        for idx, timestamp in enumerate(timestamps):
            if idx % 1000 == 0:
                print(f" Generated {idx:,} readings...")

            # Pick a random sensor
            sensor = sensor_df.iloc[random.randint(0, len(sensor_df) - 1)]
            sensor_type = sensor['sensor_type']

            # Base valut within normal range
            min_val, max_val = self.normal_range[sensor_type]
            base_value = random.uniform(min_val, max_val)

            # Add daily pattern (higner during day)
            hour = timestamp.hour
            daily_pattern = np.sin(2 * np.pi * hour / 24) * 0.1 * (max_val -  min_val)

            # Add some random noise
            noise = random.gauss(0, 0.05  * (max_val - min_val))

            is_anomaly = random.random() < 0.05
            if is_anomaly:
                anomaly_factor = random.choice([-2, 2])  # etiher too low or too high
                anomaly = anomaly_factor * (max_val - min_val) * 0.3
            else:
                anomaly = 0
            
            # Calculate Final Reading
            reading_value = base_value + daily_pattern + noise + anomaly

            # Ensure reading is within some bounds
            reading_value = max(reading_value, min_val * 0.5)
            reading_value = min(reading_value, max_val * 1.5)

            # Determine status
            if reading_value < sensor['min_threshold'] * 0.8:
                status = "LOW_ALARM"
            elif reading_value > sensor['max_threshold'] * 1.2:
                status = "HIGHT_ALARM"
            elif reading_value < sensor['min_threshold']:
                status = "LOW_WARNING"
            elif reading_value > sensor['max_threshold']:
                status = "HIGH_WARNING"
            else:
                status = "NORMAL"

            reading = {
                'reading_id' : idx + 1,
                'sensor_id' : sensor['sensor_id'],
                'timestamp' : timestamp,
                'value' : round(reading_value, 3),
                'unit' : sensor['unit'],
                'status' : status,
                'is_anomaly' : is_anomaly,
                'created_at' : datetime.now()
            }

            readings.append(reading)
        return pd.DataFrame(readings)
    
    def save_to_csv(self, sensor_df, readings_df):
        """Save data to CSV files"""
        data_dir = Path('data/raw')
        data_dir.mkdir(parents=True, exist_ok=True)

        # Save sensors
        sensors_path = data_dir / 'sensor.csv'
        sensor_df.to_csv(sensors_path, index=False, quoting=csv.QUOTE_NONNUMERIC)
        print(f"Saved sensor to {sensors_path} ({len(sensor_df)} records)")


        # Save Readings
        readings_path = data_dir / 'readings.csv'
        readings_df.to_csv(readings_path, index=False, quoting=csv.QUOTE_NONNUMERIC)
        print(f"Saved readings to {readings_path} ({len(readings_df)} records)")


        return sensors_path, readings_path

    def generate_summary_stats(self, sensor_df, readings_df):
        """Generate summary statictics"""
        print("\n" + "="*50)
        print("DATA GENERATION SUMMARY")
        print("="*50)

        print(f"\n Sensor Generated:  {len(sensor_df)}")
        print("Sensor Type Distribution: ")
        type_count = sensor_df['sensor_type'].value_counts()
        for sensor_type, count in type_count.items():
            print(f"  • {sensor_type}: {count}")

        print(f"\n Locations:")
        location_counts = sensor_df['location'].value_counts()
        for location, count in location_counts.items():
            print(f" • {location}: {count}")

        print(f"\n Readings Generated: {len(readings_df):,}")
        print(f"Time Range: {readings_df['timestamp'].min()} to {readings_df['timestamp'].max()}")

        print("\n Reading Status Distribution:")
        status_counts = readings_df['status'].value_count()
        for status, count in status_counts.items():
            percentage = (count / len(readings_df)) * 100
            print(f" • {status}: {count:,} ({percentage:.1f}%)")

        print(f"\n Anomalies Detected: {readings_df['is_anomaly'].sum():,}")

        # Basic statistics per sensor type
        print("\n Statistics by Sensor Type")
        for sensor_type in sensor_df['sensor_type'].unique():
            sensor_ids = sensor_df[sensor_df['sensor_type'] == sensor_type]['sensor_id']
            type_readings = readings_df[readings_df['sensor_id'].isin(sensor_ids)]

            if len(type_readings) > 0:
                avg_value = type_readings['value'].mean()
                min_value = type_readings['value'].min()
                max_value = type_readings['value'].max()
                print(f" • {sensor_type}: Avg={avg_value:2.f}, Min={min_value:.2f}, Max={max_value:.2f}")


def main():
        """Main function to generate sensor data"""
        print("="*50)
        print("OIL & GAS SENSOR DATA GENERATOR")
        print("="*50)

        # Initialize generator
        generator = SensorDataGenerator(
            num_sensors=15,
            num_readings=10000
        ) 


        # Generate data
        print("\n1. Generating Sensor Metadata...")
        sensors_df = generator.generate_sensors()

        print("\n2. Generating Sensor Readings...")
        readings_df = generator.generate_readings(sensors_df)

        print("\n3. Saving to CSV files....")
        sensors_path, readings_path = generator.save_to_csv(sensors_df, readings_df)

        #  Generate Summary
        generator.generate_summary_stats(sensors_df, readings_df)

        print("\n" + "="*50)
        print("DATA GENERATION COMPLETE!!")
        print("="*50)
        print(f"\n Files Created in 'data/raw': ")
        print(f" 1. {sensors_path} - Sensor Metadata")
        print(f" 2. {readings_path} - Sensor Readings")


        print("\n Next Steps:")
        print("     1. Run schema.sql to create database tables")
        print("     2. Run  etl.py to load data into postgreSQL ")
        print("     3. Run queries.sql for data analysis")



if __name__ == "__main__":
    main()