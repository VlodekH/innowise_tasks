from datetime import datetime
import os
import requests
import pandas as pd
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
        "year_month": Param("2026-01", type="string"),
        "row_limit": Param(50000, type="integer"),
    },
    tags=["snowflake", "dwh", "nyc_taxi"],
) as dag:

    @task
    def load_zones_via_pandas():
        url = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
        df = pd.read_csv(url)
        df.columns = [c.upper() for c in df.columns]

        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        conn = hook.get_conn()

        success, nchunks, nrows, _ = write_pandas(
            conn=conn,
            df=df,
            table_name="RAW_ZONES",
            database="NYC_TAXI_DWH",
            schema="STAGE_1_RAW",
            auto_create_table=False,
        )

        with conn.cursor() as cursor:
            cursor.execute(
                f"""
                INSERT INTO NYC_TAXI_DWH.AUDIT.ETL_AUDIT_LOG (procedure_name, target_table, rows_inserted, rows_updated)
                VALUES ('AIRFLOW_WRITE_PANDAS', 'STAGE_1_RAW.RAW_ZONES', {nrows}, 0);
                """
            )
        conn.close()
        return f"Loaded {nrows} rows into RAW_ZONES via write_pandas"

    @task
    def download_and_put_trips(**context):
        ym = context["params"]["year_month"]
        limit = context["params"]["row_limit"]
        url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{ym}.parquet"

        raw_path = f"/tmp/yellow_tripdata_{ym}_full.parquet"
        trimmed_path = f"/tmp/yellow_tripdata_{ym}.parquet"

        with requests.get(url, stream=True, timeout=60) as r:
            r.raise_for_status()
            with open(raw_path, "wb") as f:
                for chunk in r.iter_content(chunk_size=8192):
                    f.write(chunk)

        table = pq.read_table(raw_path).slice(0, limit)
        pq.write_table(table, trimmed_path)

        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        hook.run(
            f"PUT file://{trimmed_path} @NYC_TAXI_DWH.STAGE_1_RAW.raw_internal_stage OVERWRITE=TRUE;"
        )

        os.remove(raw_path)
        os.remove(trimmed_path)
        return f"Uploaded trimmed {ym} parquet ({limit} rows) to @raw_internal_stage"

    copy_stage_to_raw = SQLExecuteQueryOperator(
        task_id="copy_stage_to_raw",
        conn_id=SNOWFLAKE_CONN_ID,
        split_statements=True,
        sql="""
        COPY INTO NYC_TAXI_DWH.STAGE_1_RAW.RAW_TRIPS (raw_data, file_name)
        FROM (SELECT $1, METADATA$FILENAME FROM @NYC_TAXI_DWH.STAGE_1_RAW.raw_internal_stage)
        PATTERN = '.*yellow_tripdata_{{ params.year_month }}.*\\.parquet'
        FILE_FORMAT = (FORMAT_NAME = 'NYC_TAXI_DWH.STAGE_1_RAW.parquet_fmt');

        INSERT INTO NYC_TAXI_DWH.AUDIT.ETL_AUDIT_LOG (procedure_name, target_table, rows_inserted, rows_updated)
        SELECT 'AIRFLOW_COPY_INTO', 'STAGE_1_RAW.RAW_TRIPS', COUNT(*), 0
        FROM NYC_TAXI_DWH.STAGE_1_RAW.STR_RAW_TRIPS;
        """,
    )

    raw_to_dds = SQLExecuteQueryOperator(
        task_id="transform_raw_to_dds",
        conn_id=SNOWFLAKE_CONN_ID,
        sql="CALL NYC_TAXI_DWH.AUDIT.SP_RAW_TO_DDS();",
        autocommit=True
    )

    dds_to_dm = SQLExecuteQueryOperator(
        task_id="transform_dds_to_dm",
        conn_id=SNOWFLAKE_CONN_ID,
        sql="CALL NYC_TAXI_DWH.AUDIT.SP_DDS_TO_DM();",
        autocommit=True
    )

    [load_zones_via_pandas(), download_and_put_trips() >> copy_stage_to_raw] >> raw_to_dds >> dds_to_dm