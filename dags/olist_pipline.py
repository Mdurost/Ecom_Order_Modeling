from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime
from sqlalchemy import create_engine
import os
import pandas as pd

from ingestion.kaggle_ingest import run_ingestion
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator

def task_fail_alert(context):
    SlackWebhookOperator(
        task_id="slack_alert",
        http_conn_id="slack_webhook",
        message=f"DAG Failed: {context['task_instance_key_str']}"
    ).execute(context=context)

def check_freshness():
    engine = create_engine(
        f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}@postgres:5432/{os.environ['POSTGRES_DB']}"
    )
    df = pd.read_sql("SELECT MAX(order_purchase_timestamp) as max_ts, COUNT(*) as row_count FROM orders", engine)
    max_ts = df["max_ts"][0]
    row_count = df["row_count"][0]

    if row_count == 0 or max_ts is None:
        raise ValueError("Orders table is empty — ingestion may have failed!")

with DAG(
    dag_id="olist_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    default_args={
        "on_failure_callback": task_fail_alert,
        "email": ["your@email.com"],
        "email_on_failure": True
    }
) as dag:

    ingest = PythonOperator(
        task_id="kaggle_ingestion",
        python_callable=run_ingestion
    )

    freshness_check = PythonOperator(
        task_id="data_freshness_check",
        python_callable=check_freshness
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command="cd /opt/airflow/dbt && dbt snapshot --profiles-dir ."
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/dbt && dbt run --profiles-dir ."
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/airflow/dbt && dbt test --profiles-dir ."
    )

    ingest >> freshness_check >> dbt_snapshot >> dbt_run >> dbt_test