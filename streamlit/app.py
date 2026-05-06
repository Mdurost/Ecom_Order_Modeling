import streamlit as st
import pandas as pd
from sqlalchemy import create_engine
from sqlalchemy.exc import ProgrammingError

st.title("Olist Dashboard")

engine = create_engine("postgresql+psycopg2://airflow:airflow@postgres:5432/airflow")

try:
    df = pd.read_sql("SELECT * FROM metrics_orders ORDER BY date", engine)

    st.metric("Total Revenue", int(df["revenue"].sum()))
    st.metric("Total Orders", int(df["total_orders"].sum()))

    st.line_chart(df.set_index("date"))
except ProgrammingError:
    st.warning("No data available yet. Please trigger the Airflow pipeline to populate the dashboard.")
except Exception as e:
    st.error(f"Could not load data: {e}")