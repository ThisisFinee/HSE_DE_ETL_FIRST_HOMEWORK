from __future__ import annotations

from datetime import datetime
import pandas as pd

from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook


DAG_ID = "iot_temp_top_days_to_postgres"
CSV_PATH = "/opt/airflow/sources/IOT-temp.csv"
POSTGRES_CONN_ID = "postgres_default"

TABLE_DAILY_CLEAN = "iot_temp_daily_clean"
TABLE_TOP_DAYS = "iot_temp_top_days"


with DAG(
    dag_id=DAG_ID,
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["iot", "csv", "postgres"],
) as dag:

    @task
    def transform_and_load(csv_path: str = CSV_PATH) -> None:
        df = pd.read_csv(csv_path)

        df = df[df["out/in"].astype(str).str.strip().str.lower() == "in"].copy()

        dt = pd.to_datetime(df["noted_date"], format="%d-%m-%Y %H:%M", errors="coerce")
        df = df[dt.notna()].copy()
        df["noted_date"] = dt.dt.date

        df["temp"] = pd.to_numeric(df["temp"], errors="coerce")
        df = df[df["temp"].notna()].copy()

        p05 = df["temp"].quantile(0.05)
        p95 = df["temp"].quantile(0.95)
        df = df[(df["temp"] >= p05) & (df["temp"] <= p95)].copy()

        daily = (
            df.groupby("noted_date", as_index=False)
              .agg(
                  avg_temp=("temp", "mean"),
                  min_temp=("temp", "min"),
                  max_temp=("temp", "max"),
                  cnt=("temp", "size"),
              )
        )

        hottest5 = daily.nlargest(5, "avg_temp").assign(rank_type="hottest")
        coldest5 = daily.nsmallest(5, "avg_temp").assign(rank_type="coldest")
        top_days = pd.concat([hottest5, coldest5], ignore_index=True)

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        engine = hook.get_sqlalchemy_engine()

        daily.to_sql(TABLE_DAILY_CLEAN, con=engine, if_exists="replace", index=False)
        top_days.to_sql(TABLE_TOP_DAYS, con=engine, if_exists="replace", index=False)

    transform_and_load()
