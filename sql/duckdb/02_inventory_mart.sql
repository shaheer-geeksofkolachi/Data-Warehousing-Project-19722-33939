-- =====================================================================================================================
-- Phase 2 - Inventory, Expiry & Replenishment (IER) data mart.
-- Lives in the same DuckDB file as the SDI mart and REUSES the conformed dimensions dim_date (role-playing),
-- dim_medicine (SCD2) and dim_warehouse / dim_geography, so Phase 4 can combine the marts into one constellation.
-- Sources: 02_manufacturing_data, 03_manufacturer_delivery_data, 04_warehouse_data (+ 01_master_data via dim_medicine).
-- =====================================================================================================================

CREATE SEQUENCE IF NOT EXISTS seq_plant_key START 1;
CREATE SEQUENCE IF NOT EXISTS seq_carrier_key START 1;
CREATE SEQUENCE IF NOT EXISTS seq_zone_key START 1;
CREATE SEQUENCE IF NOT EXISTS seq_lot_key START 1;
CREATE SEQUENCE IF NOT EXISTS seq_inventory_profile_key START 1;

-- conformed warehouse dimension: Phase 2 adds capacity attributes (Type 1)
ALTER TABLE dim_warehouse ADD COLUMN IF NOT EXISTS total_capacity_packs BIGINT;
ALTER TABLE dim_warehouse ADD COLUMN IF NOT EXISTS storage_zones INTEGER;
ALTER TABLE dim_warehouse ADD COLUMN IF NOT EXISTS cold_chain_zones INTEGER;
ALTER TABLE dim_warehouse ADD COLUMN IF NOT EXISTS warehouse_type VARCHAR;     -- 'Regional DC' / 'Cold chain hub'
ALTER TABLE dim_warehouse ADD COLUMN IF NOT EXISTS census_region VARCHAR;

CREATE TABLE IF NOT EXISTS dim_plant (
    plant_key     INTEGER PRIMARY KEY,
    plant_id      VARCHAR NOT NULL,
    plant_gln     VARCHAR,
    plant_name    VARCHAR
);

CREATE TABLE IF NOT EXISTS dim_carrier (
    carrier_key   INTEGER PRIMARY KEY,
    carrier_id    VARCHAR NOT NULL,
    carrier_name  VARCHAR
);

CREATE TABLE IF NOT EXISTS dim_storage_zone (
    zone_key           INTEGER PRIMARY KEY,
    storage_zone_id    VARCHAR NOT NULL,
    warehouse_id       VARCHAR,
    zone_type          VARCHAR,          -- 'Ambient' / 'Cold (2-8 C)'
    storage_condition  VARCHAR
);

-- one row per warehouse lot (a released batch received into one warehouse); Type 1, expiry never changes
CREATE TABLE IF NOT EXISTS dim_lot (
    lot_key                 INTEGER PRIMARY KEY,
    warehouse_lot_id        VARCHAR NOT NULL,
    production_batch_id     VARCHAR,
    inbound_shipment_id     VARCHAR,
    inbound_shipment_line   INTEGER,
    medicine_id             VARCHAR,
    warehouse_id            VARCHAR,
    batch_expiry_date       DATE,
    first_snapshot_date     DATE
);

-- junk dimension: low-cardinality snapshot attributes
CREATE TABLE IF NOT EXISTS dim_inventory_profile (
    inventory_profile_key     INTEGER PRIMARY KEY,
    inventory_status          VARCHAR,   -- Available / Near expiry / Quarantined / Depleted / Expired
    warehouse_activity_status VARCHAR,
    cycle_count_performed     VARCHAR,
    expiry_bucket             VARCHAR    -- Expired / 0-30 / 31-60 / 61-90 / 91-180 / >180 days
);

-- ---------------------------------------------------------------------------------------------------------------
-- FACT 1: daily inventory snapshot (periodic snapshot), grain = warehouse lot x snapshot day.
-- Physically partitioned by snapshot month: each month is loaded/replaced as one unit (delete+insert of the
-- partition) and exported to Parquet as data/mart/parquet/fact_inventory_snapshot/snapshot_month=YYYY-MM/.
-- ---------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_inventory_snapshot (
    inventory_snapshot_id      VARCHAR NOT NULL,       -- degenerate
    snapshot_date_key          INTEGER NOT NULL,
    expiry_date_key            INTEGER,
    lot_key                    INTEGER NOT NULL,
    medicine_key               INTEGER NOT NULL,
    warehouse_key              INTEGER NOT NULL,
    zone_key                   INTEGER NOT NULL,
    inventory_profile_key      INTEGER NOT NULL,
    snapshot_date              DATE NOT NULL,          -- partition column
    snapshot_month             VARCHAR NOT NULL,       -- partition key 'YYYY-MM'
    days_to_expiry             INTEGER,                -- Days Remaining Shelf Life
    opening_packs              BIGINT, received_packs BIGINT, putaway_packs BIGINT, quarantine_packs BIGINT,
    available_packs            BIGINT, reserved_packs BIGINT, picked_packs BIGINT, shipped_packs BIGINT,
    transfer_in_packs          BIGINT, transfer_out_packs BIGINT, damaged_packs BIGINT, expired_packs BIGINT,
    adjustment_packs           BIGINT, closing_packs BIGINT,
    stockout_flag              INTEGER,                -- 1/0
    near_expiry_flag           INTEGER,
    fefo_compliant_flag        INTEGER,                -- as reported by the WMS
    cycle_count_variance_packs BIGINT,
    dock_to_stock_hours        DOUBLE,
    picking_accuracy_pct       DOUBLE,
    bin_capacity_packs         BIGINT,
    unit_value_usd             DOUBLE,                 -- wholesale price of the medicine version valid that day
    closing_value_usd          DOUBLE,                 -- closing_packs x unit_value_usd
    refresh_tag                VARCHAR,
    source_batch_id            VARCHAR,
    etl_loaded_at              TIMESTAMP
);

-- ---------------------------------------------------------------------------------------------------------------
-- FACT 2: production batch (accumulating snapshot): order -> start -> completion -> QC -> release
-- ---------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_production_batch (
    manufacturing_order_id     VARCHAR PRIMARY KEY,
    production_batch_id        VARCHAR,
    medicine_key               INTEGER NOT NULL,
    plant_key                  INTEGER NOT NULL,
    order_date_key             INTEGER, planned_start_date_key INTEGER, planned_completion_date_key INTEGER,
    actual_start_date_key      INTEGER, actual_completion_date_key INTEGER, release_date_key INTEGER,
    expiry_date_key            INTEGER,
    demand_signal_source       VARCHAR, planning_run_type VARCHAR, manufacturing_priority VARCHAR,
    batch_status               VARCHAR, quality_test_status VARCHAR, delay_reason VARCHAR,
    deviation_flag             INTEGER, deviation_category VARCHAR,
    planned_packs              BIGINT, actual_packs BIGINT, rejected_packs BIGINT, released_packs BIGINT,
    yield_pct                  DOUBLE,
    setup_hours                DOUBLE, run_hours DOUBLE, downtime_hours DOUBLE,
    delay_days                 INTEGER,
    order_to_release_days      INTEGER,                -- actual replenishment lead time at the plant
    planned_lead_time_days     INTEGER,
    total_cost_usd             DOUBLE, cost_per_released_pack_usd DOUBLE,
    released_shelf_life_days   INTEGER,                -- expiry - release
    refresh_tag                VARCHAR, source_batch_id VARCHAR, etl_loaded_at TIMESTAMP
);

-- ---------------------------------------------------------------------------------------------------------------
-- FACT 3: shipment line plant -> warehouse (accumulating snapshot): dispatch -> promised -> delivered -> received
-- ---------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_shipment_line (
    shipment_id                VARCHAR NOT NULL,
    shipment_line_number       INTEGER NOT NULL,
    sscc18                     VARCHAR,
    manufacturing_order_id     VARCHAR,
    production_batch_id        VARCHAR,
    medicine_key               INTEGER NOT NULL,
    plant_key                  INTEGER NOT NULL,
    warehouse_key              INTEGER NOT NULL,
    carrier_key                INTEGER NOT NULL,
    dispatch_date_key          INTEGER, promised_date_key INTEGER, delivery_date_key INTEGER,
    transport_mode             VARCHAR, shipment_status VARCHAR, delivery_exception_reason VARCHAR,
    cold_chain_required        INTEGER, temperature_excursion INTEGER,
    shipped_packs              BIGINT, received_packs BIGINT, damaged_packs BIGINT, short_packs BIGINT,
    distance_miles             INTEGER, transit_hours INTEGER,
    on_time_flag               INTEGER, in_full_flag INTEGER, otif_flag INTEGER,
    delay_days                 INTEGER,                -- actual - promised delivery
    freight_cost_usd           DOUBLE,
    refresh_tag                VARCHAR, source_batch_id VARCHAR, etl_loaded_at TIMESTAMP,
    PRIMARY KEY (shipment_id, shipment_line_number)
);

-- ---------------------------------------------------------------------------------------------------------------
-- AGGREGATE: warehouse x medicine x day, carries the dynamic inventory metrics
--   avg_daily_outflow  = trailing 28-day average of (shipped + transfer-out) packs
--   days_of_cover      = available / avg_daily_outflow
--   reorder_point_days = manufacturing lead time + average plant->warehouse transit days
--   stock_risk_band    = Stockout / High (cover < reorder point) / Medium (< reorder point + safety stock) /
--                        Healthy / Overstock (cover > 180 days or closing > bin capacity)
--   fefo_picked_packs  = packs picked from the earliest-expiring pickable lot (re-computed, not the WMS flag)
-- ---------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agg_inventory_daily (
    snapshot_date          DATE, snapshot_month VARCHAR, warehouse_key INTEGER, medicine_key_current INTEGER,
    warehouse_id           VARCHAR, medicine_id VARCHAR,
    lots                   INTEGER, closing_packs BIGINT, available_packs BIGINT, reserved_packs BIGINT,
    quarantine_packs       BIGINT, picked_packs BIGINT, outflow_packs BIGINT, received_packs BIGINT,
    expired_packs          BIGINT, damaged_packs BIGINT, bin_capacity_packs BIGINT,
    closing_value_usd      DOUBLE,
    exp_expired_packs BIGINT, exp_0_30_packs BIGINT, exp_31_60_packs BIGINT, exp_61_90_packs BIGINT,
    exp_91_180_packs BIGINT, exp_over_180_packs BIGINT,
    exp_expired_value_usd DOUBLE, exp_0_30_value_usd DOUBLE, exp_31_60_value_usd DOUBLE, exp_61_90_value_usd DOUBLE,
    min_days_to_expiry     INTEGER, weighted_days_to_expiry DOUBLE,
    stockout_lots          INTEGER, wms_fefo_picked_packs BIGINT, fefo_picked_packs BIGINT,
    avg_daily_outflow      DOUBLE, days_of_cover DOUBLE, reorder_point_days DOUBLE, safety_stock_days INTEGER,
    stock_risk_band        VARCHAR, overstock_flag INTEGER, stockout_flag INTEGER,
    refresh_tag            VARCHAR
);

CREATE OR REPLACE VIEW dim_snapshot_date AS SELECT * FROM dim_date;
CREATE OR REPLACE VIEW dim_lot_expiry_date AS SELECT * FROM dim_date;
CREATE OR REPLACE VIEW dim_dispatch_date AS SELECT * FROM dim_date;
CREATE OR REPLACE VIEW dim_release_date AS SELECT * FROM dim_date;
