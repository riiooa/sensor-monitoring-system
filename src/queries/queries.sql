-- ============================================
-- SENSOR MONITORING SYSTEM - ANALYTICAL QUERIES
-- ============================================

-- 1. BASIC QUERIES
-- Q1: Get all active sensors
SELECT
    sensor_id,
    sensor_name, 
    sensor_type,
    location,
    unit,
    installation_date,
    is_active
FROM sensor_schema.sensors
WHERE is_active = TRUE
ORDER BY sensor_type, location;

-- Q2: Get Latest 10 readings
SELECT
    r.reading_id,
    s.sensor_name,
    s.sensor_type,
    r.timestamp,
    r.value,
    r.unit,
    r.status,
    r.is_anomaly
FROM sensor_schema.readings r
JOIN sensor_schema.sensors s ON r.sensor_id = s.sensor_id
ORDER BY r.timestamp DESC
LIMIT 10;

-- 2. AGGREGATION QUERIES
-- Q3: Average temperature per sensor (last 24 hours)
SELECT
    s.sensor_id,
    s.sensor_name,
    s.location,
    COUNT(r.reading_id) AS reading_count,
    ROUND(AVG(r.value), 2) AS avg_temperature,
    ROUND(MIN(r.value), 2) AS min_temperature,
    ROUND(MAX(r.value), 2) AS max_temperature
FROM sensor_schema.readings r
JOIN sensor_schema.sensors s ON r.sensor_id = s.sensor_id
WHERE s.sensor_type = 'temperature'
    AND r.timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
GROUP BY s.sensor_id, s.sensor_name, s.location 
ORDER BY avg_temperature DESC;

-- Q4: Max Pressure by hour (last 7 days)
SELECT
    DATE_TRUNC('hour', r.timestamp) AS hour_start,
    s.sensor_name,
    s.location,
    ROUND(MAX(r.value), 2) AS max_pressure,
    ROUND(MIN(r.value), 2) AS min_pressure
FROM sensor_schema.readings r 
JOIN sensor_schema.sensors s ON r.sensor_id = s.sensor_id
WHERE s.sensor_type = 'pressure'
    AND r.timestamp >= CURRENT_TIMESTAMP - INTERVAL '7 days'
GROUP BY DATE_TRUNC('hour', r.timestamp), s.sensor_id, s.sensor_name, s.location 
ORDER BY hour_start DESC, max_pressure DESC;

-- Q5: Flow rate statistics by location
SELECT
    s.location,
    COUNT(r.reading_id) AS total_readings,
    ROUND(AVG(r.value), 2) AS avg_flow_rate,
    ROUND(MIN(r.value), 2) AS min_flow_rate,
    ROUND(MAX(r.value), 2) AS max_flow_rate,
    ROUND(STDDEV(r.value), 2) AS std_dev_flow_rate
FROM sensor_schema.readings r 
JOIN sensor_schema.sensors s ON r.sensor_id = s.sensor_id
WHERE s.sensor_type = 'flow_rate'
    AND r.timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
GROUP BY s.location
ORDER BY avg_flow_rate DESC;

-- Q6: Alert summary by sensor type (last 24 hours)
SELECT
    s.sensor_type,
    COUNT(CASE WHEN r.status = 'LOW_WARNING' THEN 1 END) AS low_warnings,
    COUNT(CASE WHEN r.status = 'HIGH_WARNING' THEN 1 END) AS high_warnings,
    COUNT(CASE WHEN r.status = 'LOW_ALARM' THEN 1 END) AS low_alarms,
    COUNT(CASE WHEN r.status = 'HIGH_ALARM' THEN 1 END) AS high_alarms,
    COUNT(r.reading_id) AS total_readings,
    ROUND(
        COUNT(CASE WHEN r.status != 'NORMAL' THEN 1 END) * 100.0 /
        NULLIF(COUNT(r.reading_id), 0), 2
    ) AS alert_percentage
FROM sensor_schema.readings r 
JOIN sensor_schema.sensors s ON r.sensor_id = s.sensor_id -- DIOPERBAIKI: Join column
WHERE r.timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours' -- DIOPERBAIKI: 'WHEN' jadi 'WHERE'
GROUP BY s.sensor_type 
ORDER BY alert_percentage DESC;

-- Q7: Anomaly detection results
SELECT
	DATE(r.timestamp) as anomaly_date,
	s.sensor_type,
	s.location,
	COUNT(*) as anomaly_count,
	ROUND(AVG(r.value), 2) as avg_anomaly_value,
	MIN(r.value) as min_anomaly_value,
	MAX(r.value) as max_anomaly_value
FROM sensor_schema.readings r
JOIN sensor_schema.sensors s ON r.sensor_id = s.sensor_id
WHERE r.is_anomaly = TRUE
GROUP BY DATE (r.timestamp), s.sensor_type, s.location
ORDER BY anomaly_date DESC, anomaly_count DESC;


-- Q8: Unacknowledged alarms
SELECT
	a.alert_id,
	s.sensor_name,
	s.sensor_type,
	s.location,
	a.alert_type,
	a.alert_level,
	a.triggered_value,
	a.threshold_value,
	a.timestamp as alert_time,
	AGE(NOW(), a.timestamp) as time_since_alert
FROM sensor_schema.alerts a
JOIN sensor_schema.sensors s ON a.sensor_id = s.sensor_id
WHERE a.is_acknowledged = FALSE
	AND a.timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
ORDER BY a.timestamp DESC;


-- 	4. TIME-SERIES ANALYSIS
-- Q9: Hourly temperature trend (last 24 hours)
SELECT 
	DATE_TRUNC('hour', r.timestamp) as hour_start,
	ROUND(AVG(r.value), 2) as avg_temperature,
	ROUND(MIN(r.value), 2) as min_temperature,
	ROUND(MAX(r.value), 2) as max_temperature,
	COUNT(r.reading_id) as reading_count
FROM sensor_schema.readings r
JOIN sensor_schema.sensors s ON r.sensor_id = s.sensor_id
WHERE s.sensor_type = 'temperature'
	END r.timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
GROUP BY DATE_TRUNC('hour', r.timestamp)
ORDER BY hour_start;


-- Q10: Daily summary (last 7 days) - For Dashboard
SELECT 
	DATE(r.timestamp) as reading_date,
	COUNT(DISTINCT r.sensor_id) as active_sensors,
	COUNT(r.reading_id) as total_readings,
	COUNT(CASE WHEN r.status != 'NORMAL' THEN 1 END) as alert_count,
	COUNT(CASE WHEN r.is_anomaly THEN 1 END) as anomaly_count,
	ROUND(
		COUNT(CASE WHEN r.status != 'NORMAL' THEN 1 END) * 100.0 /
		COUNT(r.reading_id), 2
	) as alert_rate
FROM sensor_schema.readings r
WHERE r.timestamp >= CURRENT_DATE - INTERVAL '7 days'
GROUP BY DATE(r.timestamp)
ORDER BY reading_date DESC;

-- Q11: Export sensor readings for analysis (last 30 days)
SELECT
	r.timestamp,
	s.sensor_name,
	s.sensor_type,
	s.location,
	r.value,
	r.unit,
	r.status,
	r.is_anomaly
FROM sensor_schema.readings r
JOIN sensor_schema.sensors s ON r.sensor_id = s.sensor_id
WHERE r.timestamp >= CURRENT_TIMESTAMP - INTERVAL '30 days'
ORDER BY r.timestamp DESC

-- Q12: Export daily aggregates
SELECT * FROM daily_aggregates
ORDER BY aggregate_date DESC

-- 6. DATA QUALITY 
-- Q13: Check for missing data (gaps in readings)
WITH time_series AS (
	SELECT
		sensor_id,
		timestamp,
		LAG(timestamp) OVER (PARTITION BY sensor_id ORDER BY timestamp) as prev_timestamp
	FROM sensor_schema.readings
	WHERE timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
),
gaps AS (
	SELECT
		sensor_id,
		prev_timestamp,
		timestamp,
		EXTRACT(EPOCH FROM (timestamp - prev_timestamp)) as gap_seconds
	FROM time_series
	WHERE prev_timestamp IS NOT NULL
)
SELECT
	s.sensor_name,
	s.sensor_type,
	s.location,
	COUNT(*) as gap_count,
	ROUND(AVG(gap_seconds), 0) as avg_gap_seconds,
	ROUND(MAX(gap_seconds), 0) as max_gap_seconds
FROM gaps g
JOIN sensor_schema.sensors s ON g.sensor_id = s.sensor_id
WHERE gap_seconds > 300 -- Gaps > 5 minutes
GROUP BY s.sensor_name, s.sensor_type, s.location
ORDER BY max_gap_seconds DESC;


-- Q14: Check sensor calibration status
SELECT
	sensor_name,
	sensor_type,
	location,
	calibration_due,
	CASE
		WHEN calibration_due < CURRENT_DATE THEN 'OVERDUE'
		WHEN calibration_due <= CURRENT_DATE + INTERVAL '30 days' THEN 'DUE_SOON'
		ELSE 'OK'
	END AS calibration_status,
	AGE(calibration_due, CURRENT_DATE) AS days_until_due
FROM sensor_schema.sensors
WHERE is_active = 'TRUE'
ORDER BY calibration_due;

		
-- 7. PERFORMANCE MONITORING
-- Q15: Reading frequency by sensor
SELECT
	s.sensor_name,
	s.sensor_type,
	s.location,
	COUNT(r.reading_id) AS reading_count,
	ROUND(
		COUNT(r.reading_id)	* 1.0 /
		EXTRACT(EPOCH FROM (MAX(r.timestamp) - MIN(r.timestamp)) /3600), 2
	) AS readings_per_hour,
	MIN(r.timestamp) AS fisrt_readings,
	MAX(r.timestamp) AS last_readings
FROM sensor_schema.readings r
JOIN sensor_schema.sensors s ON r.sensor_id = s.sensor_id
WHERE r.timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
GROUP BY s.sensor_name, s.sensor_type, s.location
ORDER BY readings_per_hour	DESC;

   
-- Q16: System health Overview
SELECT
    'Total Sensors' AS metric,
    COUNT(*) AS value
FROM sensor_schema.sensors 
WHERE is_active = TRUE 
UNION ALL
SELECT
    'Readings (24h)',
    COUNT(*)
FROM sensor_schema.readings
WHERE timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
UNION ALL
SELECT
    'Active Alerts',
    COUNT(*)
FROM sensor_schema.alerts 
WHERE is_acknowledged = FALSE 
    AND timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
UNION ALL
SELECT
    'Anomalies (24h)',
    COUNT(*)
FROM sensor_schema.readings
WHERE is_anomaly = TRUE 
    AND timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
UNION ALL
SELECT
    'Data Quality Score (%)', 
    ROUND(
        (1.0 - (
            SELECT COUNT(*)
            FROM sensor_schema.readings
            WHERE (value IS NULL
                OR timestamp IS NULL
                OR sensor_id IS NULL) 
                AND timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
        ) * 1.0 / NULLIF(COUNT(*), 0)) * 100, 2
    )
FROM sensor_schema.readings
WHERE timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours';








