--- SENSOR MONITORING SYSTEM -- DATABASE SCHEMA 

-- Buat Schema terlebih dahulu
CREATE SCHEMA IF NOT EXISTS sensor_schema;
-- User sensor_schema
SET search_path TO sensor_schema;



-- Hapus tabel lama jika ada (untuk reset bersih)
DROP TABLE IF EXISTS maintenance_logs CASCADE;
DROP TABLE IF EXISTS alerts CASCADE;
DROP TABLE IF EXISTS alert CASCADE;
DROP TABLE IF EXISTS readings CASCADE;
DROP TABLE IF EXISTS sensors CASCADE;

--- 1. Sensor Table (Dimension tables)
CREATE TABLE IF NOT EXISTS sensors (
    sensor_id SERIAL PRIMARY KEY,
    sensor_name VARCHAR (100) NOT NULL UNIQUE,
    sensor_type VARCHAR (50) NOT NULL
        CHECK (sensor_type IN ('temperature', 'pressure', 'flow_rate', 'vibration', 'level')),
    location VARCHAR (100) NOT NULL,
    unit VARCHAR (20) NOT NULL,
    manufacturer VARCHAR (100),
    model VARCHAR (50),
    installation_date DATE NOT NULL,
    calibration_due DATE,
    min_threshold DECIMAL(10, 3) NOT NULL,
    max_threshold DECIMAL(10, 3) NOT NULL,
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    -- Contraints
    CONSTRAINT valid_threshold CHECK (min_threshold < max_threshold),
    CONSTRAINT valid_dates CHECK (calibration_due IS NULL OR calibration_due >= installation_date) 
);

-- Indexes for sensors
CREATE INDEX IF NOT EXISTS idx_sensors_type ON sensors(sensor_type);
CREATE INDEX IF NOT EXISTS idx_sensors_location ON sensors(location);
CREATE INDEX IF NOT EXISTS idx_sensors_active ON sensors(is_active);


-- 2. READING TABLE (Fact Table - Time Series)
CREATE TABLE IF NOT EXISTS readings (
    reading_id BIGSERIAL PRIMARY KEY,
    sensor_id INT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    value DECIMAL (10, 3) NOT NULL,
    unit VARCHAR (20) NOT NULL,
    status VARCHAR (20) NOT NULL
        CHECK (status in ('NORMAL', 'LOW_WARNING', 'HIGH_WARNING', 'LOW_ALARM', 'HIGH_ALARM')),
    is_anomaly BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    -- Foreign Key 
    CONSTRAINT fk_reading_sensor
        FOREIGN KEY (sensor_id) REFERENCES sensors(sensor_id)
        ON DELETE CASCADE,

    --  Business Rules
    CONSTRAINT valid_timestamp CHECK (timestamp <= CURRENT_TIMESTAMP + INTERVAL '1 hour')
);

-- Convert to hypertable if TimescaleDB extension in available
-- CREATE EXTENSION IF NOT EXISTS Timescaledb CASCADE;
-- SELECT create_hypertable('reading', 'timestamp', if_not_exists => TRUE)

-- Indexes for readings (critical for performance)
CREATE INDEX IF NOT EXISTS idx_readings_timestamp ON readings(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_reading_sensor_time ON readings(sensor_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_reading_status ON readings(status);
CREATE INDEX IF NOT EXISTS idx_reading_anomaly ON readings(is_anomaly);
CREATE INDEX IF NOT EXISTS idx_reading_sensor_status ON readings(sensor_id, status);
CREATE INDEX IF NOT EXISTS idx_reading_value_range ON readings(value);


--- 3. ALERT TABLE ( For alert tracking )
CREATE TABLE IF NOT EXISTS alerts (
    alert_id SERIAL PRIMARY KEY,
    reading_id BIGINT NOT NULL,
    sensor_id INT NOT NULL,
    alert_type VARCHAR (20) NOT NULL
        CHECK (alert_type IN ('WARNING', 'ALARM')),
    alert_level VARCHAR (20) NOT NULL
        CHECK (alert_level IN ('LOW', 'HIGH')),
    triggered_value DECIMAL (10, 3) NOT NULL,
    threshold_value DECIMAL (10, 3) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    is_acknowledged BOOLEAN DEFAULT FALSE,
    acknowledged_by VARCHAR (100),
    acknowledged_at TIMESTAMPTZ,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    -- Foreign Keys
    CONSTRAINT fk_alert_reading
        FOREIGN KEY (reading_id) REFERENCES readings(reading_id),
    CONSTRAINT fk_alert_sensor
        FOREIGN KEY (sensor_id) REFERENCES sensors(sensor_id)
);


-- Indexes for alerts
CREATE INDEX IF NOT EXISTS idx_alert_timestamp ON alerts(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_alert_sensor ON alerts(sensor_id);
CREATE INDEX IF NOT EXISTS idx_alert_acknowledged ON alerts(is_acknowledged);

-- 4. MAINTENANCE LOGS TABLE
CREATE TABLE IF NOT EXISTS maintenance_logs (
    log_id SERIAL PRIMARY KEY,
    sensor_id INT NOT NULL,
    maintenance_type VARCHAR (50) NOT NULL
        CHECK (maintenance_type IN ('CALIBRATION', 'REPAIR', 'REPLACEMENT', 'INSPECTION')),
    description TEXT,
    performed_by VARCHAR (100),
    performed_at TIMESTAMPTZ NOT NULL,
    next_due_date DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    -- Foreign Key
    CONSTRAINT fk_maintenance_sensor
        FOREIGN KEY (sensor_id) REFERENCES sensors(sensor_id)
);

-- 5. VIEW FOR REPORTING
CREATE OR REPLACE VIEW vw_sensor_status AS 
SELECT
    s.sensor_id,
    s.sensor_name,
    s.sensor_type,
    s.location,
    s.is_active,
    COUNT(r.reading_id) AS total_readings,
    MAX(r.timestamp) AS last_reading_time,
    AVG(r.value) AS avg_value,
    MIN(r.value) AS min_value,
    MAX(r.value) AS max_value,
    SUM(CASE WHEN r.status != 'NORMAL' THEN 1 ELSE 0 END) AS alert_count
FROM sensors s
LEFT JOIN readings r ON s.sensor_id = r.sensor_id 
    AND r.timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
GROUP BY s.sensor_id, s.sensor_name, s.sensor_type, s.location, s.is_active;


-- View for hourly aggregates
CREATE OR REPLACE VIEW vw_hourly_aggregates AS
SELECT
    sensor_id,
    DATE_TRUNC('hour', timestamp) as hour_start,
    COUNT(*) as reading_count,
    AVG(value) as avg_value,
    MIN(value) as min_value,
    MAX(value) as max_value,
    SUM(CASE WHEN status != 'NORMAL' THEN 1 ELSE 0 END) as alert_count
FROM readings
WHERE timestamp >= CURRENT_TIMESTAMP - INTERVAL '7 days' 
GROUP BY sensor_id, DATE_TRUNC('hour', timestamp);



--  View for anomaly detection results
CREATE OR REPLACE VIEW vw_anomalies_summary AS
SELECT
    DATE(r.timestamp) as anomaly_date,
    s.sensor_type,
    s.location,
    COUNT(*) as anomaly_count,
    AVG(r.value) as avg_anomaly_value,
    MIN(r.value) as min_anomaly_value,
    MAX(r.value) as max_anomaly_value
FROM readings r
JOIN sensors S ON r.sensor_id = s.sensor_id
WHERE r.is_anomaly = TRUE
GROUP BY DATE(r.timestamp), s.sensor_type, s.location
ORDER BY anomaly_date DESC;

-- 6. FUNCTION AND TRIGGERS
-- Function to automaticlly create alert for abnormal readings
CREATE OR REPLACE FUNCTION create_alert_for_abnormal_reading()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.status IN ('LOW_ALARM', 'HIGH_ALARM') THEN 
        INSERT INTO alerts (
            reading_id, sensor_id, alert_type, alert_level,
            triggered_value, threshold_value, timestamp
        ) VALUES  (
            NEW.reading_id,
            NEW.sensor_id,
            'ALARM',
            CASE
                WHEN NEW.status = 'LOW_ALARM' THEN 'LOW'
                ELSE 'HIGH'
            END,
            NEW.value,
            CASE
                WHEN NEW.status = 'LOW_ALARM' THEN
                    (SELECT min_threshold FROM sensors WHERE sensor_id = NEW.sensor_id)
                ELSE
                    (SELECT max_threshold FROM sensors WHERE sensor_id = NEW.sensor_id)
            END,
            NEW.timestamp
        );
    ELSIF NEW.status IN ('LOW_WARNING', 'HIGH_WARNING') THEN 
        INSERT INTO alerts (
            reading_id, sensor_id, alert_type, alert_level,
            triggered_value, threshold_value, timestamp
        ) VALUES (
            NEW.reading_id,
            NEW.sensor_id,
            'WARNING',
            CASE
                WHEN NEW.status = 'LOW_WARNING' THEN 'LOW'
                ELSE 'HIGH'
            END,
            NEW.value,
            CASE 
                WHEN NEW.status = 'LOW_WARNING' THEN
                    (SELECT min_threshold FROM sensors WHERE sensor_id = NEW.sensor_id)
                ELSE
                    (SELECT max_threshold FROM sensors WHERE sensor_id = NEW.sensor_id)
            END,
            NEW.timestamp
        );
    END IF;

    RETURN NEW;

END;
$$ LANGUAGE plpgsql;

-- Trigger to automatically create alert
DROP TRIGGER IF EXISTS trigger_alert_on_reading ON readings;
CREATE TRIGGER trigger_alert_on_reading
    AFTER INSERT ON readings
    FOR EACH ROW
    EXECUTE FUNCTION create_alert_for_abnormal_reading();

-- Function to update sensor's updated_at timestamp
CREATE OR REPLACE FUNCTION update_sensor_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Trigger to updated_at
DROP TRIGGER IF EXISTS trigger_update_sensor_updated_at ON sensors;
CREATE TRIGGER trigger_update_sensor_updated_at
    BEFORE UPDATE ON sensors
    FOR EACH ROW
    EXECUTE FUNCTION update_sensor_updated_at();


-- 7. SAMPLE DATA INSERT (for testing)

-- Insert sample sensors (optional - usually loaded from CSV)
-- INSERT INTO sensors (sensor_name, sensor_type, location, unit, ...) VALUES ...

-- 8. COMMENTS FOR DOCEMNTATION
COMMENT ON TABLE sensors IS 'Sensor metadata and configuration information';
COMMENT ON TABLE readings IS 'Time-series sensor readings with status indicators';
COMMENT ON TABLE alerts IS 'Alert tracking for abnormal sensor readings';
COMMENT ON TABLE maintenance_logs IS 'Maintenance history for sensors';

COMMENT ON COLUMN readings.timestamp IS 'UTC timestamp of the sensor reading';
COMMENT ON COLUMN readings.status IS 'Reading status: NORMAL, LOW_WARNING, HIGH_WARNING, LOW_ALARM, HIGH_ALARM';
COMMENT ON COLUMN readings.is_anomaly IS 'Flag indicating statistical anomaly';



 --- END OF SCHEMA
 CREATE OR REPLACE FUNCTION sensor_schema.create_alert_for_abnormal_reading()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.status IN ('LOW_ALARM', 'HIGH_ALARM') THEN
        INSERT INTO sensor_schema.alerts (
            reading_id, sensor_id, alert_type, alert_level, 
            triggered_value, threshold_value, timestamp
        )
        VALUES (
            NEW.reading_id,
            NEW.sensor_id,
            'ALARM',
            CASE 
                WHEN NEW.status = 'LOW_ALARM' THEN 'LOW'
                ELSE 'HIGH'
            END,
            NEW.value,
            CASE 
                WHEN NEW.status = 'LOW_ALARM' THEN 
                    (SELECT min_threshold FROM sensor_schema.sensors WHERE sensor_id = NEW.sensor_id)
                ELSE 
                    (SELECT max_threshold FROM sensor_schema.sensors WHERE sensor_id = NEW.sensor_id)
            END,
            NEW.timestamp
        );
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;


--------------------
TRUNCATE sensor_schema.sensors CASCADE;
------------------


 select * from readings limit 4;


 SELECT * FROM sensor_schema.alerts;

 SELECT * FROM sensor_schema.daily_aggregates;