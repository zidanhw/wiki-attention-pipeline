"""
DAG: wiki_attention_pipeline
============================
Alur ELT lengkap:

    extract_wiki  ->  load_raw  ->  dbt_seed  ->  dbt_run  ->  dbt_test
       (E)              (L)        (T: data referensi, model, uji kualitas)

Cara menjalankan: buka Airflow UI -> DAG ini -> tombol "Trigger DAG".
Rentang tanggal bisa diubah di form "Trigger DAG w/ config" (default = seluruh periode).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

INGESTION = "/opt/airflow/ingestion"
DBT = "cd /opt/airflow/dbt && $DBT_BIN"

# Jinja: Airflow mengganti {{ params.start }} dengan nilai yang dipilih saat trigger.
# Sengaja BUKAN f-string, karena f-string akan "memakan" kurung kurawal {{ }}.
# Run terjadwal: params kosong -> tarik 3 hari terakhir (ds-2 s.d. ds) agar data yang terlambat terbit ikut tertambal.
# Trigger manual: isi params start/end untuk backfill rentang tertentu.
DATE_RANGE = (
    "--start {{ params.start or macros.ds_add(ds, -2) }} "
    "--end {{ params.end or ds }}"
)

default_args = {
    "owner": "finpro",
    "retries": 2,                         # kalau gagal (mis. API sibuk), coba lagi 2x
    "retry_delay": timedelta(minutes=2),  # jeda sebelum mencoba lagi
}

with DAG(
    dag_id="wiki_attention_pipeline",
    description="Wikipedia ID pageviews & edits -> PostgreSQL -> dbt",
    start_date=datetime(2026, 11, 1),
    schedule="@daily",          # tiap hari 00:00 UTC (07:00 WIB), proses data kemarin
    catchup=False,
    max_active_runs=1,      # jangan ada dua run bersamaan (hemat RAM, hindari tabrakan data)
    default_args=default_args,
    params={
        "start": Param(None, type=["null","string"],
                       description="Kosongkan untuk run harian; isi YYYY-MM-DD untuk backfill (mis. 2024-09-22)"),
        "end": Param(None, type=["null", "string"],
                     description="Kosongkan untuk run harian; isi YYYY-MM-DD untuk backfill (mis. 2026-10-31)"),
    },
    tags=["finpro", "wikipedia", "elt"],
    doc_md=__doc__,
) as dag:

    extract = BashOperator(
        task_id="extract_wiki",
        bash_command=f"python {INGESTION}/extract_wiki.py " + DATE_RANGE,
    )

    load = BashOperator(
        task_id="load_raw",
        bash_command=f"python {INGESTION}/load_raw.py " + DATE_RANGE,
    )

    dbt_seed = BashOperator(task_id="dbt_seed", bash_command=f"{DBT} seed")
    dbt_run = BashOperator(task_id="dbt_run", bash_command=f"{DBT} run")
    dbt_test = BashOperator(task_id="dbt_test", bash_command=f"{DBT} test")

    # Urutan (dependency): task kanan baru jalan kalau task kiri SUKSES
    extract >> load >> dbt_seed >> dbt_run >> dbt_test
