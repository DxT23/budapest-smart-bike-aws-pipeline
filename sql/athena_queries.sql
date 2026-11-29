-- Query 1: Verify Integrated 3-Source Data (Bikes + Weather + Holiday Flag)
SELECT 
    event_ts,
    station_name,
    num_bikes_available,
    num_docks_available,
    capacity,
    utilization_rate,
    temperature_c,
    rain_mm,
    day_type,
    is_public_holiday
FROM budapest_bike_db.budapest_bike_weather
LIMIT 15;

-- Query 2: Operations Dispatch Rebalancing Alert
SELECT 
    station_name,
    num_bikes_available,
    num_docks_available,
    capacity,
    utilization_rate,
    temperature_c,
    day_type,
    CASE 
        WHEN num_bikes_available = 0 THEN 'CRITICAL: EMPTY (Drop-off Bikes)'
        WHEN num_docks_available = 0 THEN 'CRITICAL: FULL (Pick-up Bikes)'
        WHEN utilization_rate < 0.15 THEN 'LOW STOCK'
        WHEN utilization_rate > 0.85 THEN 'NEAR FULL'
        ELSE 'BALANCED'
    END AS rebalance_action
FROM budapest_bike_db.budapest_bike_weather
WHERE num_bikes_available <= 1 OR num_docks_available <= 1
ORDER BY num_bikes_available ASC, num_docks_available DESC
LIMIT 20;

-- Query 3: KPI & Data Quality Summary
SELECT 
    day_type,
    COUNT(*) AS total_station_records,
    SUM(CASE WHEN is_empty_dock THEN 1 ELSE 0 END) AS empty_dock_incidents,
    SUM(CASE WHEN is_full_dock THEN 1 ELSE 0 END) AS full_dock_incidents,
    ROUND(AVG(utilization_rate) * 100, 1) AS avg_utilization_pct,
    ROUND(AVG(temperature_c), 1) AS avg_temp_c
FROM budapest_bike_db.budapest_bike_weather
GROUP BY day_type;
