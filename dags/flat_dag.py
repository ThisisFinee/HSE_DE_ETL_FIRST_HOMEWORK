from __future__ import annotations

import sys
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

sys.path.append("/opt/airflow")

from transformations.json_transform import flatten_json_dir_to_postgres
from transformations.xml_transform import flatten_xml_dir_to_postgres

SOURCES_DIR = "/opt/airflow/sources"
OUTPUTS_DIR = "/opt/airflow/outputs"

with DAG(
    dag_id="flatten_sources_to_linear",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["task"],
) as dag:

    with TaskGroup(group_id="flatten") as flatten_group:
        flatten_json = PythonOperator(
            task_id="json_to_postgres",
            python_callable=flatten_json_dir_to_postgres,
            op_kwargs={"in_dir": "/opt/airflow/sources"},
        )

        flatten_xml = PythonOperator(
            task_id="xml_to_postgres",
            python_callable=flatten_xml_dir_to_postgres,
            op_kwargs={"in_dir": "/opt/airflow/sources"},
        )

