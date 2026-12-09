import os
from datetime import datetime, timedelta

import psycopg2
from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.email import EmailOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

ALERT_EMAIL = os.environ.get("ALERT_EMAIL", "admin@example.com")
THRESHOLD_ROWS = 5

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "email": [ALERT_EMAIL],
    "email_on_failure": True,
    "email_on_retry": True,
}


def read_data(**context):
    """Читает данные из source-db через Connection source_db."""
    conn_info = BaseHook.get_connection("source_db")
    with psycopg2.connect(
        host=conn_info.host,
        port=conn_info.port,
        user=conn_info.login,
        password=conn_info.password,
        dbname=conn_info.schema,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM source_orders")
            row_count, total_amount = cur.fetchone()

    ti = context["ti"]
    ti.xcom_push(key="row_count", value=row_count)
    ti.xcom_push(key="total_amount", value=float(total_amount))
    print(f"Read {row_count} rows, total amount = {total_amount}")


def analyze_and_branch(**context):
    """Ветвление: если строк больше порога — высокая нагрузка, иначе низкая."""
    ti = context["ti"]
    row_count = ti.xcom_pull(key="row_count", task_ids="read_data")
    print(f"Row count = {row_count}, threshold = {THRESHOLD_ROWS}")
    if row_count > THRESHOLD_ROWS:
        print("→ high-volume path")
        return "path_high_volume"
    print("→ low-volume path")
    return "path_low_volume"


def flaky_task(**context):
    """Имитирует нестабильный шаг: падает на первой попытке, succeeds на retry.
    Если передать conf={'scenario': 'fail'} — падает всегда (демо failure-email)."""
    ti = context["ti"]
    conf = context["dag_run"].conf or {}
    scenario = conf.get("scenario", "retry_success")

    if scenario == "fail":
        raise ValueError("Simulated permanent failure (scenario=fail)")

    if ti.try_number == 1:
        raise ValueError("Simulated transient failure — will retry")

    print(f"Succeeded on attempt {ti.try_number}")


with DAG(
    dag_id="batch_poc",
    description="POC: batch pipeline with branching, retry, email",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["poc", "batch", "task1"],
) as dag:

    read = PythonOperator(
        task_id="read_data",
        python_callable=read_data,
    )

    branch = BranchPythonOperator(
        task_id="analyze_and_branch",
        python_callable=analyze_and_branch,
    )

    high = EmptyOperator(task_id="path_high_volume")
    low = EmptyOperator(task_id="path_low_volume")

    flaky = PythonOperator(
        task_id="flaky_task",
        python_callable=flaky_task,
        trigger_rule="none_failed_min_one_success",
    )

    send_success_email = EmailOperator(
        task_id="send_success_email",
        to=[ALERT_EMAIL],
        subject="[Airflow] batch_poc SUCCESS",
        html_content="""
            <h3>Batch pipeline succeeded</h3>
            <p><b>Rows read:</b> {{ ti.xcom_pull(task_ids='read_data', key='row_count') }}</p>
            <p><b>Total amount:</b> {{ ti.xcom_pull(task_ids='read_data', key='total_amount') }}</p>
            <p><b>DAG:</b> {{ dag.dag_id }} | <b>Run:</b> {{ run_id }}</p>
        """,
        trigger_rule="none_failed_min_one_success",
    )

    read >> branch >> [high, low] >> flaky >> send_success_email