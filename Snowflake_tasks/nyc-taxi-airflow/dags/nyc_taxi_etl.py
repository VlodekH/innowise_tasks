from contextlib import closing
from datetime import datetime
import os
import tempfile
from uuid import uuid4

import requests
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from airflow.sdk import DAG, task, Param
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from snowflake.connector.pandas_tools import write_pandas

SNOWFLAKE_CONN_ID = "snowflake_default"

with DAG(
    dag_id="nyc_taxi_dwh_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    params={
        "year_month": Param("2026-01", type="string", pattern=r"^[0-9]{4}-(0[1-9]|1[0-2])$"),
        "row_limit": Param(50000, type="integer", minimum=1),
    },
    tags=["snowflake", "dwh", "nyc_taxi"],
) as dag:

    @task(max_active_tis_per_dag=1)
    def load_zones_via_pandas():
        url = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
        df = pd.read_csv(url)
        df.columns = [c.upper() for c in df.columns]
        if df.empty or df["LOCATIONID"].isna().any() or not df["LOCATIONID"].is_unique:
            raise ValueError("The taxi zone lookup must contain rows with unique, non-null LOCATIONIDs")

        staging_name = f"RAW_ZONES_LOAD_{uuid4().hex.upper()}"
        staging_table = f"NYC_TAXI_DWH.STAGE_1_RAW.{staging_name}"
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)

        with closing(hook.get_conn()) as conn, conn.cursor() as cursor:
            cursor.execute(f"CREATE TEMPORARY TABLE {staging_table} LIKE NYC_TAXI_DWH.STAGE_1_RAW.RAW_ZONES")
            success, _, nrows, _ = write_pandas(
                conn=conn,
                df=df,
                table_name=staging_name,
                database="NYC_TAXI_DWH",
                schema="STAGE_1_RAW",
                auto_create_table=False,
                overwrite=False,
            )
            if not success or nrows != len(df):
                raise RuntimeError(f"Taxi zone staging load was incomplete: loaded {nrows} of {len(df)} rows")

            # Publish the snapshot and audit together, emitting only actual changes to the stream.
            cursor.execute("BEGIN TRANSACTION")
            try:
                cursor.execute(
                    f"""
                    MERGE INTO NYC_TAXI_DWH.STAGE_1_RAW.RAW_ZONES AS target
                    USING {staging_table} AS source
                        ON target.LOCATIONID = source.LOCATIONID
                    WHEN MATCHED AND (
                        target.BOROUGH IS DISTINCT FROM source.BOROUGH OR
                        target.ZONE IS DISTINCT FROM source.ZONE OR
                        target.SERVICE_ZONE IS DISTINCT FROM source.SERVICE_ZONE
                    ) THEN UPDATE SET
                        target.BOROUGH = source.BOROUGH,
                        target.ZONE = source.ZONE,
                        target.SERVICE_ZONE = source.SERVICE_ZONE,
                        target.LOAD_TIMESTAMP = CURRENT_TIMESTAMP()
                    WHEN NOT MATCHED THEN INSERT (LOCATIONID, BOROUGH, ZONE, SERVICE_ZONE)
                        VALUES (source.LOCATIONID, source.BOROUGH, source.ZONE, source.SERVICE_ZONE)
                    """
                )
                rows_inserted, rows_updated = cursor.fetchone()
                cursor.execute(
                    f"""
                    DELETE FROM NYC_TAXI_DWH.STAGE_1_RAW.RAW_ZONES
                    WHERE NOT EXISTS (
                        SELECT 1 FROM {staging_table} AS source WHERE source.LOCATIONID = RAW_ZONES.LOCATIONID
                    )
                    """
                )
                cursor.execute(
                    """
                    INSERT INTO NYC_TAXI_DWH.AUDIT.ETL_AUDIT_LOG
                        (procedure_name, target_table, rows_inserted, rows_updated)
                    VALUES ('AIRFLOW_WRITE_PANDAS', 'STAGE_1_RAW.RAW_ZONES', %s, %s);
                    """,
                    (rows_inserted, rows_updated),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

        return f"RAW_ZONES: {rows_inserted} inserted, {rows_updated} updated from {nrows} staged rows"

    @task
    def download_and_put_trips(**context):
        ym = context["params"]["year_month"]
        limit = context["params"]["row_limit"]
        url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{ym}.parquet"

        # TemporaryDirectory cleans up disk space automatically even on failure
        with tempfile.TemporaryDirectory() as tmp_dir:
            raw_path = os.path.join(tmp_dir, f"yellow_tripdata_{ym}_full.parquet")
            trimmed_path = os.path.join(tmp_dir, f"yellow_tripdata_{ym}.parquet")

            with requests.get(url, stream=True, timeout=60) as r:
                r.raise_for_status()
                with open(raw_path, "wb") as f:
                    for chunk in r.iter_content(chunk_size=65536):
                        f.write(chunk)

            # Stream only the first batch of `limit` rows instead of loading full file into RAM
            parquet_file = pq.ParquetFile(raw_path)
            first_batch = next(parquet_file.iter_batches(batch_size=limit))
            trimmed_table = pa.Table.from_batches([first_batch])
            pq.write_table(trimmed_table, trimmed_path)

            hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
            hook.run(
                f"PUT file://{trimmed_path} @NYC_TAXI_DWH.STAGE_1_RAW.raw_internal_stage "
                "AUTO_COMPRESS=FALSE OVERWRITE=TRUE;"
            )

        return f"Uploaded trimmed {ym} parquet ({trimmed_table.num_rows} rows) to @raw_internal_stage"


    copy_stage_to_raw = SQLExecuteQueryOperator(
        task_id="copy_stage_to_raw",
        conn_id=SNOWFLAKE_CONN_ID,
        autocommit=True,
        sql="CALL NYC_TAXI_DWH.STAGE_1_RAW.SP_STAGE_TO_RAW(%(year_month)s);",
        parameters={"year_month": "{{ params.year_month }}"},
    )

    raw_to_dds = SQLExecuteQueryOperator(
        task_id="transform_raw_to_dds",
        conn_id=SNOWFLAKE_CONN_ID,
        sql="CALL NYC_TAXI_DWH.AUDIT.SP_RAW_TO_DDS();",
        autocommit=True,
    )

    dds_to_dm = SQLExecuteQueryOperator(
        task_id="transform_dds_to_dm",
        conn_id=SNOWFLAKE_CONN_ID,
        sql="CALL NYC_TAXI_DWH.AUDIT.SP_DDS_TO_DM();",
        autocommit=True,
    )

    [load_zones_via_pandas(), download_and_put_trips() >> copy_stage_to_raw] >> raw_to_dds >> dds_to_dm
