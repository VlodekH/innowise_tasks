USE ROLE SYSADMIN;
USE WAREHOUSE TAXI_WH;
USE DATABASE NYC_TAXI_DWH;

-- ============================================================================
-- 1. STAGE 1 (RAW) -> STAGE 2 (DDS)
-- ============================================================================
CREATE OR REPLACE PROCEDURE NYC_TAXI_DWH.AUDIT.SP_RAW_TO_DDS()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
    v_zones_affected INT DEFAULT 0;
    v_trips_affected INT DEFAULT 0;
BEGIN
    -- 1. Idempotent & deduplicated merge for Zones
    MERGE INTO NYC_TAXI_DWH.STAGE_2_DDS.DDS_ZONES AS target
    USING (
        SELECT 
            LocationID AS location_id,
            TRIM(Borough) AS borough,
            TRIM(Zone) AS zone_name,
            TRIM(service_zone) AS service_zone
        FROM NYC_TAXI_DWH.STAGE_1_RAW.STR_RAW_ZONES
        WHERE LocationID IS NOT NULL
          AND METADATA$ACTION = 'INSERT'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY LocationID ORDER BY load_timestamp DESC) = 1
    ) AS src
    ON target.location_id = src.location_id
    WHEN MATCHED AND (
        target.borough IS DISTINCT FROM src.borough OR
        target.zone_name IS DISTINCT FROM src.zone_name OR
        target.service_zone IS DISTINCT FROM src.service_zone
    ) THEN UPDATE SET
        target.borough = src.borough,
        target.zone_name = src.zone_name,
        target.service_zone = src.service_zone,
        target.updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (location_id, borough, zone_name, service_zone)
        VALUES (src.location_id, src.borough, src.zone_name, src.service_zone);

    v_zones_affected := SQLROWCOUNT;

    INSERT INTO NYC_TAXI_DWH.AUDIT.ETL_AUDIT_LOG (procedure_name, target_table, rows_inserted, rows_updated)
    VALUES ('SP_RAW_TO_DDS', 'STAGE_2_DDS.DDS_ZONES', :v_zones_affected, 0);

    -- 2. Deduplicated merge & safe timestamp parsing for Trips
    MERGE INTO NYC_TAXI_DWH.STAGE_2_DDS.DDS_TRIPS AS target
    USING (
        SELECT
            MD5(
                COALESCE(raw_data:VendorID::VARCHAR, '') || '_' ||
                COALESCE(raw_data:tpep_pickup_datetime::VARCHAR, '') || '_' ||
                COALESCE(raw_data:tpep_dropoff_datetime::VARCHAR, '') || '_' ||
                COALESCE(raw_data:PULocationID::VARCHAR, '') || '_' ||
                COALESCE(raw_data:DOLocationID::VARCHAR, '') || '_' ||
                COALESCE(raw_data:total_amount::VARCHAR, '')
            ) AS trip_id,
            raw_data:VendorID::INT AS vendor_id,
            COALESCE(
                TRY_TO_TIMESTAMP_NTZ(raw_data:tpep_pickup_datetime::VARCHAR),
                TO_TIMESTAMP_NTZ(TRY_TO_NUMBER(raw_data:tpep_pickup_datetime::VARCHAR), 6)
            ) AS pickup_datetime,
            COALESCE(
                TRY_TO_TIMESTAMP_NTZ(raw_data:tpep_dropoff_datetime::VARCHAR),
                TO_TIMESTAMP_NTZ(TRY_TO_NUMBER(raw_data:tpep_dropoff_datetime::VARCHAR), 6)
            ) AS dropoff_datetime,
            COALESCE(raw_data:passenger_count::INT, 1) AS passenger_count,
            raw_data:trip_distance::FLOAT AS trip_distance,
            raw_data:PULocationID::INT AS pu_location_id,
            raw_data:DOLocationID::INT AS do_location_id,
            COALESCE(raw_data:payment_type::INT, 5) AS payment_type_id,
            raw_data:fare_amount::FLOAT AS fare_amount,
            raw_data:tip_amount::FLOAT AS tip_amount,
            raw_data:total_amount::FLOAT AS total_amount
        FROM NYC_TAXI_DWH.STAGE_1_RAW.STR_RAW_TRIPS
        WHERE METADATA$ACTION = 'INSERT'
          AND raw_data:total_amount::FLOAT > 0 
          AND raw_data:trip_distance::FLOAT >= 0
          AND raw_data:tpep_pickup_datetime IS NOT NULL
        QUALIFY ROW_NUMBER() OVER (PARTITION BY trip_id ORDER BY load_timestamp DESC) = 1
    ) AS src
    ON target.trip_id = src.trip_id
    WHEN NOT MATCHED THEN INSERT (
        trip_id, vendor_id, pickup_datetime, dropoff_datetime, passenger_count,
        trip_distance, pu_location_id, do_location_id, payment_type_id,
        fare_amount, tip_amount, total_amount
    ) VALUES (
        src.trip_id, src.vendor_id, src.pickup_datetime, src.dropoff_datetime, src.passenger_count,
        src.trip_distance, src.pu_location_id, src.do_location_id, src.payment_type_id,
        src.fare_amount, src.tip_amount, src.total_amount
    );

    v_trips_affected := SQLROWCOUNT;

    INSERT INTO NYC_TAXI_DWH.AUDIT.ETL_AUDIT_LOG (procedure_name, target_table, rows_inserted, rows_updated)
    VALUES ('SP_RAW_TO_DDS', 'STAGE_2_DDS.DDS_TRIPS', :v_trips_affected, 0);

    RETURN 'DDS Processed - Zones: ' || :v_zones_affected || ', Trips: ' || :v_trips_affected;
END;
$$;

-- ============================================================================
-- 2. STAGE 2 (DDS) -> STAGE 3 (DM)
-- ============================================================================
CREATE OR REPLACE PROCEDURE NYC_TAXI_DWH.AUDIT.SP_DDS_TO_DM()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
    v_dim_zones INT DEFAULT 0;
    v_fact_trips INT DEFAULT 0;
BEGIN
    -- 1. Update DIM_ZONES dimension
    MERGE INTO NYC_TAXI_DWH.STAGE_3_DM.DIM_ZONES AS target
    USING (
        SELECT location_id, borough, zone_name, service_zone
        FROM NYC_TAXI_DWH.STAGE_2_DDS.STR_DDS_ZONES
        WHERE METADATA$ACTION = 'INSERT'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY location_id ORDER BY updated_at DESC) = 1
    ) AS src
    ON target.location_id = src.location_id
    WHEN MATCHED AND (
        target.borough IS DISTINCT FROM src.borough OR
        target.zone_name IS DISTINCT FROM src.zone_name OR
        target.service_zone IS DISTINCT FROM src.service_zone
    ) THEN UPDATE SET
        target.borough = src.borough,
        target.zone_name = src.zone_name,
        target.service_zone = src.service_zone
    WHEN NOT MATCHED THEN INSERT (location_id, borough, zone_name, service_zone)
        VALUES (src.location_id, src.borough, src.zone_name, src.service_zone);

    v_dim_zones := SQLROWCOUNT;

    INSERT INTO NYC_TAXI_DWH.AUDIT.ETL_AUDIT_LOG (procedure_name, target_table, rows_inserted, rows_updated)
    VALUES ('SP_DDS_TO_DM', 'STAGE_3_DM.DIM_ZONES', :v_dim_zones, 0);

    -- 2. Load FACT_TRIPS fact table
    MERGE INTO NYC_TAXI_DWH.STAGE_3_DM.FACT_TRIPS AS target
    USING (
        SELECT 
            trip_id,
            DATE(pickup_datetime) AS pickup_date,
            pickup_datetime,
            dropoff_datetime,
            pu_location_id,
            do_location_id,
            payment_type_id,
            passenger_count,
            trip_distance,
            fare_amount,
            tip_amount,
            total_amount
        FROM NYC_TAXI_DWH.STAGE_2_DDS.STR_DDS_TRIPS
        WHERE METADATA$ACTION = 'INSERT'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY trip_id ORDER BY pickup_datetime DESC) = 1
    ) AS src
    ON target.trip_id = src.trip_id
    WHEN NOT MATCHED THEN INSERT (
        trip_id, pickup_date, pickup_datetime, dropoff_datetime,
        pu_location_id, do_location_id, payment_type_id,
        passenger_count, trip_distance, fare_amount, tip_amount, total_amount
    ) VALUES (
        src.trip_id, src.pickup_date, src.pickup_datetime, src.dropoff_datetime,
        src.pu_location_id, src.do_location_id, src.payment_type_id,
        src.passenger_count, src.trip_distance, src.fare_amount, src.tip_amount, src.total_amount
    );

    v_fact_trips := SQLROWCOUNT;

    INSERT INTO NYC_TAXI_DWH.AUDIT.ETL_AUDIT_LOG (procedure_name, target_table, rows_inserted, rows_updated)
    VALUES ('SP_DDS_TO_DM', 'STAGE_3_DM.FACT_TRIPS', :v_fact_trips, 0);

    RETURN 'DM Processed - Dim Zones: ' || :v_dim_zones || ', Fact Trips: ' || :v_fact_trips;
END;
$$;

-- Grant execution rights to Airflow service role
GRANT USAGE ON PROCEDURE NYC_TAXI_DWH.AUDIT.SP_RAW_TO_DDS() TO ROLE ETL_ROLE;
GRANT USAGE ON PROCEDURE NYC_TAXI_DWH.AUDIT.SP_DDS_TO_DM() TO ROLE ETL_ROLE;