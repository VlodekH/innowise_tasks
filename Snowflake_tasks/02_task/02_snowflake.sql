-- Run in the schema that contains the existing test_2 procedure.
/* Inactive example fixture from the exercise. The batch below calls the installed test_2.
USE DATABASE NYC_TAXI_DWH;
CREATE OR REPLACE PROCEDURE test_2(
    p_batch_date VARCHAR,
    p_cutoff_ts  VARCHAR,
    p_prev_date  VARCHAR
)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN
    RETURN 'Executed test_2(' || :p_batch_date || ', ' || :p_cutoff_ts || ', ' || :p_prev_date || ')';
END;
$$;
*/

CREATE OR REPLACE PROCEDURE run_test_2_batch()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_arg1 DATE;
    v_arg2 TIMESTAMP_NTZ;
    v_arg3 DATE;
    v_count INT DEFAULT 0;
    cur CURSOR FOR
        WITH batch_inputs(step_num, arg1, arg2) AS (
            SELECT * FROM VALUES
                (1,  '2025-02-06', '2025-02-12 09:38:25.999982000'),
                (2,  '2025-02-14', '2025-02-14 16:17:14.095384000'),
                (3,  '2025-02-20', '2025-02-21 08:41:53.643244000'),
                (4,  '2025-02-25', '2025-03-11 15:52:28.575590000'),
                (5,  '2025-03-06', '2025-03-13 15:35:21.729785000'),
                (6,  '2025-03-13', '2025-03-13 16:32:27.178218000'),
                (7,  '2025-03-20', '2025-03-26 08:35:19.585812000'),
                (8,  '2025-03-27', '2025-03-28 07:23:03.611707000'),
                (9,  '2025-04-07', '2025-04-08 18:57:03.804270000'),
                (10, '2025-04-10', '2025-04-15 11:19:51.275211000'),
                (11, '2025-04-14', '2025-04-15 14:34:32.097939000'),
                (12, '2025-04-24', '2025-04-24 14:41:48.705573000'),
                (13, '2025-05-02', '2025-05-08 11:05:44.640510000'),
                (14, '2025-05-15', '2025-05-21 10:00:08.361011000'),
                (15, '2025-05-22', '2025-05-28 08:07:06.096731000'),
                (16, '2025-05-29', '2025-05-30 10:01:45.906511000'),
                (17, '2025-06-05', '2025-06-09 09:22:04.668390000'),
                (18, '2025-06-19', '2025-07-03 08:27:40.115104000'),
                (19, '2025-06-26', '2025-07-03 09:15:38.292950000'),
                (20, '2025-07-03', '2025-07-07 10:53:30.915895000')
        )
        SELECT
            CAST(arg1 AS DATE) AS arg1,
            CAST(arg2 AS TIMESTAMP_NTZ) AS arg2,
            CAST(LAG(arg1, 1, '2025-01-28') OVER (ORDER BY step_num) AS DATE) AS arg3
        FROM batch_inputs
        ORDER BY step_num;
BEGIN
    FOR rec IN cur DO
        v_arg1 := rec.arg1;
        v_arg2 := rec.arg2;
        v_arg3 := rec.arg3;

        CALL test_2(:v_arg1, :v_arg2, :v_arg3);
        v_count := v_count + 1;
    END FOR;

    RETURN 'Successfully executed test_2 ' || :v_count || ' times.';
END;
$$;

-- Run with AUTOCOMMIT = TRUE and no active transaction. test_2 keeps its transaction scope.
CALL run_test_2_batch();
