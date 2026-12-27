-- =====================================================================================================================
-- Phase 3 - End-to-End Traceability & Cold Chain Performance (TCP) data mart.
-- Same DuckDB warehouse as Phases 1-2. Reuses the conformed dimensions dim_date, dim_medicine (SCD2), dim_warehouse,
-- dim_storage_zone, dim_lot, dim_carrier and dim_plant, and the Phase 2 fact_shipment_line (carrier OTIF / freight).
-- Sources: 07_iot_streaming_data (sensor readings), 03_manufacturer_delivery_data, 04_warehouse_data.
-- =====================================================================================================================

CREATE SEQUENCE IF NOT EXISTS seq_device_key START 1;
CREATE SEQUENCE IF NOT EXISTS seq_vehicle_key START 1;

-- IoT device (logger): fixed warehouse-zone loggers and per-shipment multi-sensor GPS loggers (Type 1)
CREATE TABLE IF NOT EXISTS dim_device (
    device_key        INTEGER PRIMARY KEY,
    device_id         VARCHAR NOT NULL,
    device_type       VARCHAR,
    asset_type        VARCHAR,            -- 'WarehouseZone' / 'Shipment'
    source_stream     VARCHAR,            -- MQTT topic
    warehouse_id      VARCHAR,
    storage_zone_id   VARCHAR,
    shipment_id       VARCHAR,
    first_seen_utc    TIMESTAMP,
    last_seen_utc     TIMESTAMP
);

-- transport unit (sealed vehicle / container) that carried one shipment: carrier x mode x seal (Type 1)
CREATE TABLE IF NOT EXISTS dim_vehicle (
    vehicle_key            INTEGER PRIMARY KEY,
    vehicle_id             VARCHAR NOT NULL,     -- 'VEH-' || seal number
    seal_number            VARCHAR,
    carrier_id             VARCHAR,
    carrier_name           VARCHAR,
    transport_mode         VARCHAR,              -- Road / Refrigerated road / Air
    temperature_controlled VARCHAR,              -- 'Y' for refrigerated road / air
    shipment_id            VARCHAR
);

-- ---------------------------------------------------------------------------------------------------------------
-- FACT 1: sensor reading (transaction grain), partitioned by event month (Parquet: event_month=YYYY-MM).
-- Dynamic range validation: limits come from the medicine carried (shipments) or the zone's storage condition
-- (warehouse zones), not from the logger's own configuration; the source breach flags are kept for comparison.
-- ---------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_sensor_reading (
    sensor_reading_id       VARCHAR PRIMARY KEY,
    event_ts_utc            TIMESTAMP NOT NULL,
    event_hour_utc          TIMESTAMP NOT NULL,
    event_date_key          INTEGER NOT NULL,
    event_month             VARCHAR NOT NULL,     -- partition key
    device_key              INTEGER NOT NULL,
    asset_type              VARCHAR,
    warehouse_key           INTEGER,              -- zone readings
    zone_key                INTEGER,              -- zone readings
    shipment_id             VARCHAR,              -- in-transit readings
    vehicle_key             INTEGER,
    carrier_key             INTEGER,
    medicine_key            INTEGER,              -- in-transit readings (medicine on the shipment)
    temperature_c           DOUBLE, relative_humidity_pct DOUBLE, shock_g DOUBLE, latitude DOUBLE, longitude DOUBLE,
    door_open_flag          INTEGER, battery_level_pct DOUBLE, signal_strength_dbm DOUBLE,
    logger_min_temp_c       DOUBLE, logger_max_temp_c DOUBLE, logger_max_humidity_pct DOUBLE,
    allowed_min_temp_c      DOUBLE, allowed_max_temp_c DOUBLE, allowed_max_humidity_pct DOUBLE,
    limit_source            VARCHAR,              -- 'medicine' / 'zone condition'
    limit_mismatch_flag     INTEGER,              -- logger configured with other limits than allowed
    temp_deviation_c        DOUBLE,               -- distance outside the allowed range (0 if inside)
    temp_breach_flag        INTEGER,              -- dynamic (pipeline)
    humidity_breach_flag    INTEGER,              -- dynamic (pipeline)
    shock_flag              INTEGER,              -- shock > 2.5 G
    src_temp_breach_flag    INTEGER, src_humidity_breach_flag INTEGER, src_alert_severity VARCHAR,
    reading_quality         VARCHAR, valid_flag INTEGER,   -- 0 = suspect / physically impossible (excluded from exposure)
    data_latency_seconds    INTEGER, late_arrival_flag INTEGER,
    ingest_mode             VARCHAR,              -- batch (history) / stream (micro-batch)
    refresh_tag             VARCHAR, source_batch_id VARCHAR, etl_loaded_at TIMESTAMP
);

-- ---------------------------------------------------------------------------------------------------------------
-- FACT 2: hourly thermal exposure (periodic snapshot, device x hour) - the aggregate the micro-batch keeps current.
-- MKT (mean kinetic temperature, dH/R = 10,000 K) is stored as an additive Arrhenius sum so it rolls up correctly:
--     MKT = 10000 / -ln( SUM(arrhenius_sum) / SUM(valid_readings) ) - 273.15
-- ---------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_thermal_exposure_hourly (
    event_hour_utc          TIMESTAMP NOT NULL,
    event_date_key          INTEGER, event_month VARCHAR,
    device_key              INTEGER NOT NULL, asset_type VARCHAR,
    warehouse_key           INTEGER, zone_key INTEGER, shipment_id VARCHAR, vehicle_key INTEGER, carrier_key INTEGER,
    medicine_key            INTEGER,
    readings                INTEGER, valid_readings INTEGER,
    avg_temp_c              DOUBLE, min_temp_c DOUBLE, max_temp_c DOUBLE,
    avg_humidity_pct        DOUBLE, max_humidity_pct DOUBLE,
    allowed_min_temp_c      DOUBLE, allowed_max_temp_c DOUBLE,
    temp_breach_readings    INTEGER, humidity_breach_readings INTEGER, shock_events INTEGER, door_open_events INTEGER,
    minutes_out_of_range    DOUBLE,               -- breach readings x sampling interval
    degree_minutes_excess   DOUBLE,               -- sum(deviation x interval): thermal exposure dose
    max_deviation_c         DOUBLE, max_shock_g DOUBLE,
    arrhenius_sum           DOUBLE,               -- sum(exp(-10000 / (T + 273.15))) over valid readings
    sampling_interval_min   DOUBLE,
    refresh_tag             VARCHAR,
    PRIMARY KEY (event_hour_utc, device_key)
);

-- ---------------------------------------------------------------------------------------------------------------
-- FACT 3: excursion (event grain): consecutive out-of-range readings of one device form one excursion;
-- linked to the warehouse lots stored in the zone (storage) or the batch on the shipment (transit) = traceability.
-- ---------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_excursion (
    excursion_id            VARCHAR PRIMARY KEY,
    device_key              INTEGER, asset_type VARCHAR, excursion_type VARCHAR,  -- High temperature / Low temperature / Humidity / Shock
    warehouse_key           INTEGER, zone_key INTEGER, shipment_id VARCHAR, vehicle_key INTEGER, carrier_key INTEGER,
    medicine_key            INTEGER, production_batch_id VARCHAR,
    start_ts_utc            TIMESTAMP, end_ts_utc TIMESTAMP, start_date_key INTEGER,
    readings                INTEGER, duration_minutes DOUBLE,
    peak_temp_c             DOUBLE, low_temp_c DOUBLE, max_deviation_c DOUBLE, degree_minutes_excess DOUBLE,
    peak_humidity_pct       DOUBLE, peak_shock_g DOUBLE,
    severity                VARCHAR,              -- Critical (>= 2 C or >= 120 min, or shock >= 4 G) / Major / Minor
    affected_lots           INTEGER, affected_packs BIGINT, affected_value_usd DOUBLE,
    alert_status            VARCHAR,              -- 'Open' (last 7 days of data) / 'Closed'
    refresh_tag             VARCHAR
);

-- excursion x lot bridge (many-to-many): which lots were exposed to which excursion
CREATE TABLE IF NOT EXISTS bridge_excursion_lot (
    excursion_id VARCHAR, lot_key INTEGER, medicine_key INTEGER, production_batch_id VARCHAR,
    exposed_packs BIGINT, exposed_value_usd DOUBLE
);

-- ---------------------------------------------------------------------------------------------------------------
-- FACT 4: batch cold-chain integrity (accumulating snapshot, one row per production batch): end-to-end trace
-- release -> shipment(s) -> transit telemetry -> warehouse lots -> zone telemetry, with an integrity verdict.
-- ---------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_batch_integrity (
    production_batch_id     VARCHAR PRIMARY KEY,
    manufacturing_order_id  VARCHAR, medicine_key INTEGER, plant_key INTEGER,
    release_date_key        INTEGER, cold_chain_flag VARCHAR,
    shipments               INTEGER, shipment_lines INTEGER, carriers INTEGER,
    transit_readings        INTEGER, transit_hours_monitored DOUBLE, transit_mkt_c DOUBLE, transit_max_temp_c DOUBLE,
    transit_temp_breaches   INTEGER, transit_shock_events INTEGER, wms_temperature_excursion_flags INTEGER,
    lots                    INTEGER, warehouses INTEGER, storage_excursions INTEGER, storage_excursion_minutes DOUBLE,
    storage_mkt_c           DOUBLE, packs_on_hand BIGINT, value_on_hand_usd DOUBLE, exposed_value_usd DOUBLE,
    integrity_status        VARCHAR,              -- Compliant / Shock in transit / Excursion in transit / Excursion in storage
    release_decision        VARCHAR,              -- Release / Investigate / Quarantine
    integrity_score         DOUBLE,               -- 100 - penalties
    refresh_tag             VARCHAR, etl_loaded_at TIMESTAMP
);
