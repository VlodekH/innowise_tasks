USE ROLE SYSADMIN;
USE WAREHOUSE TAXI_WH;
USE DATABASE NYC_TAXI_DWH;
USE SCHEMA STAGE_3_DM;

-- Use isolated transient tables so the examples leave the reporting tables intact.
SET demo_suffix = REPLACE(UUID_STRING(), '-', '_');
SET demo_table = 'TT_FARES_' || $demo_suffix;
SET demo_clone = 'TT_FARES_CLONE_' || $demo_suffix;

CREATE TRANSIENT TABLE IDENTIFIER($demo_table) (
    trip_id NUMBER,
    fare_amount NUMBER(12,2)
);

INSERT INTO IDENTIFIER($demo_table) (trip_id, fare_amount)
VALUES (1, 25.00), (2, 40.00);

UPDATE IDENTIFIER($demo_table) SET fare_amount = 0 WHERE trip_id = 1;
SET update_query_id = LAST_QUERY_ID();

-- DML 1: Restore a previous value from the historical version of the table.
UPDATE IDENTIFIER($demo_table)
SET fare_amount = (
    SELECT fare_amount
    FROM IDENTIFIER($demo_table) BEFORE (STATEMENT => $update_query_id)
    WHERE trip_id = 1
)
WHERE trip_id = 1;

DELETE FROM IDENTIFIER($demo_table) WHERE trip_id = 2;
SET delete_query_id = LAST_QUERY_ID();

-- DML 2: Reinsert a deleted row from the historical version of the table.
INSERT INTO IDENTIFIER($demo_table) (trip_id, fare_amount)
SELECT trip_id, fare_amount
FROM IDENTIFIER($demo_table) BEFORE (STATEMENT => $delete_query_id)
WHERE trip_id = 2;

-- DDL 1: Create a zero-copy clone as of immediately before the update.
CREATE TRANSIENT TABLE IDENTIFIER($demo_clone)
CLONE IDENTIFIER($demo_table) BEFORE (STATEMENT => $update_query_id);

-- DDL 2: Restore that clone after dropping it.
DROP TABLE IDENTIFIER($demo_clone);
UNDROP TABLE IDENTIFIER($demo_clone);

SELECT 'restored table' AS demo, COUNT(*) AS row_count, SUM(fare_amount) AS fare_total
FROM IDENTIFIER($demo_table)
UNION ALL
SELECT 'historical clone', COUNT(*), SUM(fare_amount)
FROM IDENTIFIER($demo_clone);

DROP TABLE IDENTIFIER($demo_clone);
DROP TABLE IDENTIFIER($demo_table);
