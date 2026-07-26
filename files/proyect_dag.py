from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.email import send_email
from datetime import datetime, timedelta
import pandas as pd
from pathlib import Path
import logging

logger = logging.getLogger(__name__)

RAW_PATH = Path("/opt/airflow/data/raw")
STAGING_FILE = Path("/opt/airflow/data/staging")


def task_failed_email(context):
    ti = context["task_instance"]

    dag_id = ti.dag_id
    task_id = ti.task_id
    execution_date = context.get("logical_date")
    exception = context.get("exception")
    log_url = ti.log_url

    subject = f"QuickCart pipeline failed: {dag_id}"

    body = f"""
    <h2>QuickCart Task Failed</h2>

    <b>DAG:</b> {dag_id}<br>
    <b>Task:</b> {task_id}<br>
    <b>Execution date:</b> {execution_date}<br><br>

    <b>Error:</b><br>
    <pre>{exception}</pre>

    <br>

    <a href="{log_url}">View Airflow Logs</a>
    """

    send_email(
        to="vicky@gmail.com",
        subject=subject,
        html_content=body
    )
def success_email(context):
    ti = context["task_instance"]

    dag_id = ti.dag_id
    execution_date = context.get("logical_date")
    
    subject = f"QuickCart pipeline completed: {dag_id}"
    body = f"""
    <h2>QuickCart pipeline completed successfully</h2>

    <b>DAG:</b> {dag_id}<br>
    <b>Execution date:</b> {execution_date}<br><br>
    """
    # Se ejecuta directamente como código Python puro
    send_email(
        to='vicky@gmail.com',
        subject=subject,
        html_content=body
    )

default_args = {
    "owner": "retail_team",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": task_failed_email
}

def validate_files_data():
    logger.info("Validation task started")

    clickstream_df = pd.read_csv(RAW_PATH / "clickstream.csv")
    customers_df = pd.read_csv(RAW_PATH / "customers.csv")
    orders_df = pd.read_csv(RAW_PATH / "orders.csv")
    products_df = pd.read_csv(RAW_PATH / "products.csv")

    # Clickstream validations
    logger.info("Starting clickstream validation")
    if clickstream_df["event_id"].isnull().any():
        raise ValueError("Null event_id values detected at clickstrem.csv!")
    if clickstream_df["event_type"].isnull().any():
        raise ValueError("Null event_type values detected at clickstrem.csv!")
    
    # Customers validation
    logger.info("Starting customers validation")
    if customers_df.isnull().values.any():
        raise ValueError("Null values detected at customers.csv!")
    
    # Orders validation
    logger.info("Starting orders validation")
    if orders_df.isnull().values.any():
        raise ValueError("Null values detected at orders.csv!")
    
    if (orders_df["unit_price"] <= 0).any():
        raise ValueError("Negative unit_prices found at order.csv!")
    
    if (orders_df["quantity"] <= 0).any():
        raise ValueError("Negative quantities found at order.csv!")
    
    # Products validation
    logger.info("Starting products validation")
    if products_df.isnull().values.any():
        raise ValueError("Null values detected at products.csv!")
    
    if (products_df["cost_price"] <= 0).any():
        raise ValueError("Negative unit_prices found at products.csv!")
    
    if (products_df["selling_price"] <= 0).any():
        raise ValueError("Negative quantities found at products.csv!")


    logger.info("Validation completed successfully!")

def transform_files_data():
    logger.info("Transformation task started")

    clickstream_df = pd.read_csv(RAW_PATH / "clickstream.csv")
    customers_df = pd.read_csv(RAW_PATH / "customers.csv")
    orders_df = pd.read_csv(RAW_PATH / "orders.csv")
    products_df = pd.read_csv(RAW_PATH / "products.csv")

    # Clickstream transformation
    logger.info("Starting clickstream transformation")
    clickstream_df["event_timestamp"] = pd.to_datetime(clickstream_df["event_timestamp"], format='mixed', dayfirst=True, utc=True)
    clickstream_df = clickstream_df.fillna({'customer_id': "User not logged in"})
    clickstream_df = clickstream_df.fillna({'device_type': "Other"})
    clickstream_df = clickstream_df.dropna(subset=['page_url'])
   
    for col in clickstream_df.columns:
        if pd.api.types.is_string_dtype(clickstream_df[col]):
            clickstream_df[col] = clickstream_df[col].str.strip().str.lower().str.replace(r"[ -]", "_", regex=True)
    clickstream_df["event_type"]=clickstream_df["event_type"].replace({"serach":"search","logout":"log_out","pageview":"page_view"})

    # Customers transformation
    logger.info("Starting customers transformation")
    customers_df["customer_name"]=customers_df["customer_name"].str.strip().str.title()
    customers_df["city"]=customers_df["city"].str.strip().str.title()
    
    # Order transformation
    logger.info("Starting orders transformation")
    orders_df["total_sales"] = orders_df["quantity"] * orders_df["unit_price"]

    # Products transformation
    logger.info("Starting products transformation")
    products_df["profit"] = products_df["selling_price"] - products_df["cost_price"]

    logger.info("Saving transformed files into staging")
    clickstream_df.to_csv(STAGING_FILE / "clickstream.csv", index=False)
    orders_df.to_csv(STAGING_FILE / "orders.csv", index=False)
    customers_df.to_csv(STAGING_FILE / "customers.csv", index=False)
    products_df.to_csv(STAGING_FILE / "products.csv", index=False)

    logger.info("Transformation completed successfully")


with DAG(
    dag_id="QuickCart_ingestion_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="0 2 * * *",
    catchup=False,
    default_args=default_args,
    on_success_callback = success_email
) as dag:

    wait_for_clickstream = FileSensor(
        task_id="wait_for_clickstream_file",
        filepath="data/raw/clickstream.csv",
        poke_interval=30,
        timeout=60, #cambiar por 300
        mode="poke"
    )
    wait_for_customers = FileSensor(
        task_id="wait_for_customers_file",
        filepath= "data/raw/customers.csv",
        poke_interval=30,
        timeout=60, #cambiar por 300
        mode="poke"
    )
    wait_for_orders = FileSensor(
        task_id="wait_for_orders_file",
        filepath="data/raw/orders.csv",
        poke_interval=30,
        timeout=60, #cambiar por 300
        mode="poke"
    )
    wait_for_products = FileSensor(
        task_id="wait_for_products_file",
        filepath="data/raw/products.csv",
        poke_interval=30,
        timeout=60, #cambiar por 300
        mode="poke"
    )

    validate_task = PythonOperator(
        task_id="validate_files_data",
        python_callable=validate_files_data
    )

    transform_task = PythonOperator(
        task_id="transform_files_data",
        python_callable=transform_files_data
    )

[wait_for_clickstream, wait_for_customers, wait_for_orders, wait_for_products] >> validate_task >> transform_task