"""
Olist E-Commerce ETL Pipeline
------------------------------
Extrae datos del dataset Olist (Kaggle), los carga en PostgreSQL (raw layer)
y dispara dbt para transformar al Data Warehouse.

Frecuencia: diaria (simula ingesta incremental)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
import os
import logging

logger = logging.getLogger(__name__)

DATA_PATH = "/opt/airflow/data"
RAW_CONN = "olist_raw"

default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

TABLES = {
    "orders":              "olist_orders_dataset.csv",
    "order_items":         "olist_order_items_dataset.csv",
    "customers":           "olist_customers_dataset.csv",
    "products":            "olist_products_dataset.csv",
    "sellers":             "olist_sellers_dataset.csv",
    "order_reviews":       "olist_order_reviews_dataset.csv",
    "order_payments":      "olist_order_payments_dataset.csv",
    "geolocation":         "olist_geolocation_dataset.csv",
    "product_translation": "product_category_name_translation.csv",
}


def load_table_to_raw(table_name: str, filename: str) -> None:
    """Carga un CSV crudo a la capa raw de PostgreSQL."""
    filepath = os.path.join(DATA_PATH, filename)

    if not os.path.exists(filepath):
        raise FileNotFoundError(
            f"Archivo no encontrado: {filepath}\n"
            f"Descargá el dataset desde: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce\n"
            f"y copiá los CSVs a la carpeta ./data/"
        )

    logger.info(f"Cargando {filename} → tabla raw.{table_name}")
    df = pd.read_csv(filepath, low_memory=False)

    df["_ingested_at"] = datetime.utcnow()
    df["_source_file"] = filename

    hook = PostgresHook(postgres_conn_id=RAW_CONN)
    engine = hook.get_sqlalchemy_engine()

    df.to_sql(
        name=table_name,
        schema="raw",
        con=engine,
        if_exists="replace",
        index=False,
        chunksize=10_000,
        method="multi",
    )

    logger.info(f"  OK — {len(df):,} filas cargadas en raw.{table_name}")


def run_data_quality_checks() -> None:
    """Validaciones básicas post-ingesta."""
    hook = PostgresHook(postgres_conn_id=RAW_CONN)

    checks = [
        ("raw.orders",       "SELECT COUNT(*) FROM raw.orders",                          90_000),
        ("raw.order_items",  "SELECT COUNT(*) FROM raw.order_items",                     110_000),
        ("raw.customers",    "SELECT COUNT(DISTINCT customer_unique_id) FROM raw.customers", 90_000),
        ("duplicados",       "SELECT COUNT(*) FROM (SELECT order_id, COUNT(*) c FROM raw.orders GROUP BY 1 HAVING c > 1) t", -1),
    ]

    errors = []
    for name, query, min_count in checks:
        result = hook.get_first(query)[0]
        if min_count >= 0 and result < min_count:
            errors.append(f"FAIL [{name}]: {result} < {min_count} esperados")
        elif min_count == -1 and result > 0:
            errors.append(f"FAIL [duplicados en orders]: {result} duplicados encontrados")
        else:
            logger.info(f"  PASS [{name}]: {result}")

    if errors:
        raise ValueError("Data quality checks fallaron:\n" + "\n".join(errors))

    logger.info("Todos los data quality checks pasaron.")


with DAG(
    dag_id="olist_etl_pipeline",
    description="Pipeline ETL completo para e-commerce Olist",
    default_args=default_args,
    schedule_interval="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["olist", "etl", "ecommerce", "portfolio"],
    doc_md=__doc__,
) as dag:

    create_raw_schema = BashOperator(
        task_id="create_raw_schema",
        bash_command="""
            python -c "
from airflow.providers.postgres.hooks.postgres import PostgresHook
hook = PostgresHook(postgres_conn_id='olist_raw')
hook.run('CREATE SCHEMA IF NOT EXISTS raw;')
print('Schema raw creado/verificado.')
"
        """,
    )

    load_tasks = []
    for table, filename in TABLES.items():
        task = PythonOperator(
            task_id=f"load_{table}",
            python_callable=load_table_to_raw,
            op_kwargs={"table_name": table, "filename": filename},
        )
        load_tasks.append(task)

    quality_checks = PythonOperator(
        task_id="data_quality_checks",
        python_callable=run_data_quality_checks,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/dbt_project && dbt run --profiles-dir . --target prod",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/airflow/dbt_project && dbt test --profiles-dir . --target prod",
    )

    notify_success = BashOperator(
        task_id="notify_success",
        bash_command='echo "Pipeline completado exitosamente: $(date)"',
    )

    create_raw_schema >> load_tasks >> quality_checks >> dbt_run >> dbt_test >> notify_success
