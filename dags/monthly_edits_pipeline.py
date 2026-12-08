"""
DAG: monthly_edits_pipeline
============================
Menarik ulang data EDITS satu bulan penuh, karena API edits Wikimedia
terbit sebagai snapshot bulanan (data bulan lalu baru tersedia awal bulan).

Alur: extract_wiki (--only edits) -> load_raw (--only edits)
      -> dbt_seed -> dbt_run -> dbt_test

Jadwal: tanggal 5 tiap bulan, 12:00 WIB. Rentang = bulan sebelumnya.

Trigger manual / backfill:
  SELALU isi params start dan end (YYYY-MM-DD), contoh 2026-10-01 s.d. 2026-11-30.
  Jika dikosongkan, rentang dihitung dari jadwal tanggal 5 terakhir,
  sehingga trigger sebelum tanggal 5 bisa menarik dua bulan lalu.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

INGESTION = "/opt/airflow/ingestion"
DBT = "cd /opt/airflow/dbt && $DBT_BIN"


# Run terjadwal: params kosong -> tarik bulan sebelumnya.
# Trigger manual: isi params start/end untuk isi manual rentang tertentu.
DATE_RANGE = (
        "--start {{ params.start or data_interval_end.subtract(months=1).start_of('month').to_date_string() }} "
        "--end   {{ params.end   or data_interval_end.subtract(months=1).end_of('month').to_date_string() }} "
    )
EDITS_ONLY = (
        "--only edits"
)

default_args = {
    "owner": "finpro",
    "retries": 2,                         # kalau gagal, coba lagi 2x
    "retry_delay": timedelta(minutes=2),  # jeda sebelum mencoba lagi
}

with DAG(
    dag_id="monthly_edits_pipeline",
    description="Wikipedia ID monthly edits -> PostgreSQL -> dbt",
    start_date=datetime(2026, 11, 1),
    schedule="0 5 5 * *",          # tiap bulan tanggal 5 05:00 UTC (12:00 WIB)
    catchup=False,
    max_active_runs=1,      # jangan ada dua run bersamaan (hemat RAM, hindari tabrakan data)
    default_args=default_args,
    params={
        "start": Param(None, type=["null", "string"],
                    description="Kosongkan untuk bulan lalu. Backfill: YYYY-MM-DD"),
        "end":   Param(None, type=["null", "string"],
                    description="Kosongkan untuk bulan lalu. Backfill: YYYY-MM-DD"),
    },
    tags=["finpro", "wikipedia", "elt"],
    doc_md=__doc__,
) as dag:

    extract = BashOperator(
        task_id="extract_wiki",
        bash_command=f"python {INGESTION}/extract_wiki.py " + DATE_RANGE + EDITS_ONLY,
    )

    load = BashOperator(
        task_id="load_raw",
        bash_command=f"python {INGESTION}/load_raw.py " + DATE_RANGE + EDITS_ONLY,
    )

    dbt_seed = BashOperator(task_id="dbt_seed", bash_command=f"{DBT} seed")
    dbt_run = BashOperator(task_id="dbt_run", bash_command=f"{DBT} run")
    dbt_test = BashOperator(task_id="dbt_test", bash_command=f"{DBT} test")

    # Urutan (dependency):
    extract >> load >> dbt_seed >> dbt_run >> dbt_test
