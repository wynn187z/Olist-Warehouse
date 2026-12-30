FROM apache/airflow:2.10.3-python3.11

# Thư viện Python cho các script ingestion chạy trực tiếp trong container Airflow
RUN pip install --no-cache-dir \
    "psycopg[binary]>=3.2.0" \
    "python-dotenv>=1.0.0"

# Cài dbt-postgres vào venv riêng để tránh xung đột dependency với Airflow 2.10.3
# rồi symlink duy nhất binary `dbt` vào ~/.local/bin (đã có sẵn trong PATH)
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir --upgrade pip \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-postgres>=1.8.0" \
    && mkdir -p /home/airflow/.local/bin \
    && ln -sf /home/airflow/dbt-venv/bin/dbt /home/airflow/.local/bin/dbt
