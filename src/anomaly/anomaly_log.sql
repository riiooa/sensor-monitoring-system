-- Run this in DBeaver or psql
SET search_path TO sensor_schema;

-- Create anomaly_log table if not exists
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

-- Create index for faster queries
CREATE INDEX IF NOT EXISTS idx_anomaly_log_detected_at ON anomaly_log(detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_anomaly_log_method ON anomaly_log(method);
CREATE INDEX IF NOT EXISTS idx_anomaly_log_sensor ON anomaly_log(sensor_id);