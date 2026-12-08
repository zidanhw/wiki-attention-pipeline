"""
LOAD (huruf L di ELT)
=====================
Memuat file Parquet hasil extract_wiki.py ke PostgreSQL, database `warehouse`,
schema `raw`, TANPA mengubah isinya (transformasi = tugas dbt).

Idempoten: untuk rentang tanggal yang dimuat, baris lama di tabel DIHAPUS dulu,
baru diisi ulang -- dalam satu transaksi. Dijalankan 1x atau 5x hasilnya sama.

Cara pakai (di dalam container), rentang harus sama dengan saat extract:
    python /opt/airflow/ingestion/load_raw.py
    python /opt/airflow/ingestion/load_raw.py --start 2026-10-01 --end 2026-10-31
"""
import argparse
import os
from datetime import date
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

RAW_DIR = Path(os.environ.get("RAW_DIR", "/opt/airflow/data/raw"))

TABLES = {
    "pageviews": """
        CREATE TABLE IF NOT EXISTS raw.pageviews (
            article_id   TEXT,
            title        TEXT,
            date         DATE,
            views        INTEGER,
            extracted_at TIMESTAMPTZ
        )""",
    "edits": """
        CREATE TABLE IF NOT EXISTS raw.edits (
            article_id   TEXT,
            title        TEXT,
            date         DATE,
            edits        INTEGER,
            net_bytes    BIGINT,
            abs_bytes    BIGINT,
            extracted_at TIMESTAMPTZ
        )""",
}


def connect():
    return psycopg2.connect(
        host=os.environ.get("WAREHOUSE_HOST", "postgres"),
        dbname=os.environ.get("WAREHOUSE_DB", "warehouse"),
        user=os.environ.get("WAREHOUSE_USER", "postgres"),
        password=os.environ.get("WAREHOUSE_PASSWORD", "postgres"),
    )


def load_table(cur, name, start, end):
    path = RAW_DIR / name / f"{name}_{start:%Y%m%d}_{end:%Y%m%d}.parquet"
    if not path.exists():
        raise SystemExit(f"File tidak ada: {path}\nJalankan extract_wiki.py dengan rentang yang sama dulu.")
    df = pd.read_parquet(path)

    cur.execute(TABLES[name])
    cur.execute(f"DELETE FROM raw.{name} WHERE date BETWEEN %s AND %s", (start, end))
    deleted = cur.rowcount

    # Rentang pendek (run harian) bisa tanpa data sama sekali, mis. tidak ada edit 3 hari.
    # File kosong -> rentang ini memang kosong: hapus saja, tidak ada yang dimasukkan.
    if df.empty:
        print(f"raw.{name:<10} hapus {deleted:>6} baris lama, masukkan      0 baris baru (file kosong)")
        return

    df["date"] = pd.to_datetime(df["date"], format="%Y%m%d").dt.date
    cols = list(df.columns)
    execute_values(cur, f"INSERT INTO raw.{name} ({', '.join(cols)}) VALUES %s",
                   # astype(object): angka numpy -> angka Python biasa (psycopg2 tidak kenal numpy)
                   df.astype(object).itertuples(index=False, name=None), page_size=5000)
    print(f"raw.{name:<10} hapus {deleted:>6} baris lama, masukkan {len(df):>6} baris baru")

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--start", default="2024-09-22")
    p.add_argument("--end", default="2026-10-31")
    p.add_argument("--only", choices=["all","pageviews","edits"], default="all", help="data yang dimuat (default: all)")
    a = p.parse_args()
    start, end = date.fromisoformat(a.start), date.fromisoformat(a.end)

    with connect() as conn:            # 'with' = satu transaksi: sukses semua atau batal semua
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS raw")
            if a.only in ("all", "pageviews"):
                load_table(cur, "pageviews", start, end)
            if a.only in ("all", "edits"):
                load_table(cur, "edits", start, end)
    conn.close()
    print("Selesai.")


if __name__ == "__main__":
    main()
