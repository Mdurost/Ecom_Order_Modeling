import os
import pandas as pd
from kaggle.api.kaggle_api_extended import KaggleApi
from sqlalchemy import create_engine

DATASET = "olistbr/brazilian-ecommerce"

def run_ingestion():
    api = KaggleApi()
    api.authenticate()

    api.dataset_download_files(DATASET, path="/opt/airflow/data", unzip=True)

    engine = create_engine(
        f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}@postgres:5432/{os.environ['POSTGRES_DB']}"
    )

    orders = pd.read_csv("/opt/airflow/data/olist_orders_dataset.csv")
    order_items = pd.read_csv("/opt/airflow/data/olist_order_items_dataset.csv")

    orders.drop_duplicates(subset=["order_id"], inplace=True)

    orders.to_sql("orders", engine, if_exists="append", index=False)
    order_items.to_sql("order_items", engine, if_exists="append", index=False)