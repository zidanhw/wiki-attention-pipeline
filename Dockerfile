# Image Airflow + library ingestion + dbt.
# Dibangun otomatis saat: docker compose up --build
FROM apache/airflow:2.10.5-python3.11

# Library untuk extract & load
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt

# dbt di virtualenv terpisah agar dependensinya tidak bentrok dengan Airflow.
# dbt-core DIKUNCI ke 1.9: tanpa ini pip mengambil dbt-core 2.x yang belum mendukung Postgres.
RUN python -m venv /home/airflow/dbt_venv && \
    PIP_USER=false /home/airflow/dbt_venv/bin/pip install --no-cache-dir "dbt-core~=1.9.0" "dbt-postgres~=1.9.0"
ENV DBT_BIN=/home/airflow/dbt_venv/bin/dbt \
    DBT_PROFILES_DIR=/opt/airflow/dbt

