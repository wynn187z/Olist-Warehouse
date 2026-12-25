"""Airflow DAG điều phối ingestion và dbt cho Olist Warehouse.

Chạy với LocalExecutor, catchup=False, hỗ trợ backfill qua DAG params (start_date, end_date).
"""

from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
except ImportError:
    DAG = None  # Cho phép import/compile kiểm tra cú pháp khi chưa cài Airflow local
    BashOperator = None


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

if DAG is not None and BashOperator is not None:
    with DAG(
        dag_id="olist_warehouse_pipeline",
        default_args=DEFAULT_ARGS,
        description="Orchestrate Olist ingestion and dbt models with optional backfill params",
        schedule="@daily",
        start_date=datetime(2025, 1, 1),
        catchup=False,
        params={
            "start_date": None,
            "end_date": None,
        },
        tags=["olist", "dwh", "dbt"],
    ) as dag:
        dbt_run = BashOperator(
            task_id="dbt_run",
            bash_command=(
                "cd /opt/airflow/dbt && "
                "{% if params.start_date and params.end_date %}"
                "dbt run --vars '{\"start_date\": \"{{ params.start_date }}\", "
                "\"end_date\": \"{{ params.end_date }}\"}'"
                "{% else %}"
                "dbt run"
                "{% endif %}"
            ),
        )

        dbt_test = BashOperator(
            task_id="dbt_test",
            bash_command="cd /opt/airflow/dbt && dbt test",
        )

        dbt_run >> dbt_test
