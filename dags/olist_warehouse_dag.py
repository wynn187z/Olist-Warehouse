"""Airflow DAG điều phối ingestion và dbt cho Olist Warehouse.

Chạy với LocalExecutor, catchup=False, max_active_runs=1.
Hỗ trợ backfill theo khoảng ngày và tùy chọn skip batch / full refresh qua Airflow Params.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from textwrap import dedent

try:
    from airflow.models.param import Param
    from airflow.operators.bash import BashOperator

    from airflow import DAG
except ImportError:
    DAG = None  # Cho phép import/compile kiểm tra cú pháp khi chưa cài Airflow local
    Param = None
    BashOperator = None


AIRFLOW_HOME = "/opt/airflow"
DBT_PROJECT_DIR = "/opt/airflow/dbt"
DBT_PROFILES_DIR = "/tmp/dbt_profiles"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

if DAG is not None and Param is not None and BashOperator is not None:
    with DAG(
        dag_id="olist_warehouse_pipeline",
        default_args=DEFAULT_ARGS,
        description="Orchestrate Olist batch ingestion, dbt models, tests, and freshness checks",
        schedule="@daily",
        start_date=datetime(2025, 1, 1, tzinfo=UTC),
        catchup=False,
        max_active_runs=1,
        params={
            "start_date": Param(
                default=None,
                type=["null", "string"],
                description="Ngày bắt đầu backfill (YYYY-MM-DD). Để trống nếu chạy incremental thường.",
            ),
            "end_date": Param(
                default=None,
                type=["null", "string"],
                description="Ngày kết thúc backfill (YYYY-MM-DD). Phải nhập đủ cả start_date và end_date.",
            ),
            "skip_batch_load": Param(
                default=False,
                type="boolean",
                description="Bỏ qua bước nạp batch OLTP -> DWH raw (dùng khi chỉ backfill dbt).",
            ),
            "full_refresh": Param(
                default=False,
                type="boolean",
                description="Chạy dbt run --full-refresh để dựng lại các bảng incremental.",
            ),
        },
        tags=["olist", "dwh", "dbt", "batch"],
    ) as dag:
        prepare_dbt_profile = BashOperator(
            task_id="prepare_dbt_profile",
            bash_command=dedent(
                f"""
                set -euo pipefail
                mkdir -p "{DBT_PROFILES_DIR}"
                cp "{DBT_PROJECT_DIR}/profiles.yml.example" "{DBT_PROFILES_DIR}/profiles.yml"
                if [ ! -d "{DBT_PROJECT_DIR}/dbt_packages/dbt_utils" ]; then
                    dbt deps --project-dir "{DBT_PROJECT_DIR}" --profiles-dir "{DBT_PROFILES_DIR}"
                fi
                dbt debug --connection --project-dir "{DBT_PROJECT_DIR}" --profiles-dir "{DBT_PROFILES_DIR}"
                """
            ).strip(),
        )

        batch_load_oltp_to_raw = BashOperator(
            task_id="batch_load_oltp_to_raw",
            bash_command=dedent(
                f"""
                set -euo pipefail
                SKIP_BATCH="{{{{ 'true' if params.skip_batch_load else 'false' }}}}"
                if [ "${{SKIP_BATCH}}" = "true" ]; then
                    echo "Skipping batch load because skip_batch_load=true"
                    exit 0
                fi
                cd "{AIRFLOW_HOME}"
                python -m ingestion.batch_load
                """
            ).strip(),
        )

        dbt_run = BashOperator(
            task_id="dbt_run",
            bash_command=dedent(
                f"""
                set -euo pipefail
                START_DATE="{{{{ (params.start_date or '') | trim }}}}"
                END_DATE="{{{{ (params.end_date or '') | trim }}}}"
                FULL_REFRESH="{{{{ 'true' if params.full_refresh else 'false' }}}}"

                if {{ [ -n "${{START_DATE}}" ] && [ -z "${{END_DATE}}" ]; }} || {{ [ -z "${{START_DATE}}" ] && [ -n "${{END_DATE}}" ]; }}; then
                    echo "ERROR: Both start_date and end_date must be provided together for backfill." >&2
                    exit 1
                fi

                if [ -n "${{START_DATE}}" ] && [ -n "${{END_DATE}}" ]; then
                    if ! echo "${{START_DATE}}" | grep -Eq '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$' || \
                       ! echo "${{END_DATE}}" | grep -Eq '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$'; then
                        echo "ERROR: start_date and end_date must match YYYY-MM-DD." >&2
                        exit 1
                    fi
                    if [[ "${{START_DATE}}" > "${{END_DATE}}" ]]; then
                        echo "ERROR: start_date (${{START_DATE}}) must be <= end_date (${{END_DATE}})." >&2
                        exit 1
                    fi
                fi

                DBT_CMD=(dbt run --project-dir "{DBT_PROJECT_DIR}" --profiles-dir "{DBT_PROFILES_DIR}")
                if [ "${{FULL_REFRESH}}" = "true" ]; then
                    DBT_CMD+=(--full-refresh)
                fi
                if [ -n "${{START_DATE}}" ] && [ -n "${{END_DATE}}" ]; then
                    DBT_CMD+=(--vars "{{\\"start_date\\": \\"${{START_DATE}}\\", \\"end_date\\": \\"${{END_DATE}}\\"}}")
                fi

                echo "Running: ${{DBT_CMD[*]}}"
                "${{DBT_CMD[@]}}"
                """
            ).strip(),
        )

        dbt_test = BashOperator(
            task_id="dbt_test",
            bash_command=dedent(
                f"""
                set -euo pipefail
                dbt test --project-dir "{DBT_PROJECT_DIR}" --profiles-dir "{DBT_PROFILES_DIR}"
                """
            ).strip(),
        )

        dbt_source_freshness = BashOperator(
            task_id="dbt_source_freshness",
            bash_command=dedent(
                f"""
                set -euo pipefail
                dbt source freshness --project-dir "{DBT_PROJECT_DIR}" --profiles-dir "{DBT_PROFILES_DIR}"
                """
            ).strip(),
        )

        (
            prepare_dbt_profile
            >> batch_load_oltp_to_raw
            >> dbt_run
            >> dbt_test
            >> dbt_source_freshness
        )
