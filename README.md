# Wiki Attention Pipeline

**Dinamika atensi publik terhadap peristiwa politik di Wikipedia bahasa Indonesia pada masa pemerintahan Prabowo.**

Pipeline batch harian (ditambah DAG bulanan untuk melengkapi data edits) yang menarik data kunjungan (pageviews) dan penyuntingan (edits) 57 artikel Wikipedia dari Wikimedia API, memuatnya ke PostgreSQL, lalu mengubahnya dengan dbt menjadi model data yang mengukur lonjakan atensi di sekitar 35 peristiwa politik. Artikel dan peristiwa dikurasi secara manual, masih bisa dikembangkan lagi agar dimensi data lebih banyak.

Final project Bootcamp Data Engineering Dibimbing.

---

## Pertanyaan yang dijawab

Wikipedia dipakai sebagai "termometer" atensi publik, dengan dua kelompok pengguna:

| | Pertanyaan | Metrik utama |
|---|---|---|
| **PS1 — Pembaca** | Seberapa besar lonjakan pageviews artikel politik di sekitar peristiwa, berapa lama bertahan, dan apakah berbeda menurut jenis peristiwa & kategori artikel? | `spike_ratio`, `peak_views`, `total_views_window`, `days_to_baseline` |
| **PS2 — Penyunting** | Seberapa besar lonjakan aktivitas edit dibanding kondisi normal, dan apakah edit memuncak lebih cepat atau lebih lambat dari pageviews? | `total_edits_window`, `edit_spike_ratio`, `peak_lag_days` |

---

## Alur data

```mermaid
flowchart LR
    A[Wikimedia API<br/>Pageviews · Edits · Bytes] -->|extract_wiki.py| B[(Parquet<br/>data/raw/)]
    B -->|load_raw.py| C[(PostgreSQL<br/>schema raw)]
    S[Seeds CSV<br/>35 peristiwa · 57 artikel · 92 pasangan · 5 judul lama] -->|dbt seed| R[(schema ref)]
    C -->|dbt run| D[staging<br/>view]
    R --> D
    D --> E[mart<br/>dim · fact · bridge]
    E -->|dbt test| F[Data lolos test]
    E -.-> G[Metabase<br/>Dashboard]
```

Diorkestrasi oleh DAG Airflow harian `wiki_attention_pipeline` (pageviews + edits), dibantu DAG bulanan `monthly_edits_pipeline` (edits saja, lihat di bawah):

```
extract_wiki >> load_raw >> dbt_seed >> dbt_run >> dbt_test
```

| Task | Yang dikerjakan |
|---|---|
| `extract_wiki` | Memanggil Wikimedia API untuk rentang tanggal, lalu menulis `data/raw/<nama>/<nama>_<start>_<end>.parquet` (menimpa file yang sama bila diulang) |
| `load_raw` | Memuat file Parquet ke tabel `raw`. Data lama di rentang tanggal yang sama dihapus dulu, lalu diisi ulang, sehingga load berulang tidak membuat data dobel. Hapus dan isi dijalankan sebagai satu paket: kalau gagal di tengah, semuanya dibatalkan. |
| `dbt_seed` | Memuat data referensi (peristiwa, artikel, pasangan, judul lama) dari CSV |
| `dbt_run` | Membangun 12 model (5 staging + 7 marts) di dalam PostgreSQL |
| `dbt_test` | Menjalankan 35 test kualitas data |

### Penjadwalan, retry & idempoten

DAG berjalan setiap hari pukul 07:00 WIB (@daily, 00:00 UTC) dan selalu menarik tiga hari terakhir, sehingga data yang terlambat terbit di API ikut terambil pada run berikutnya. Penarikan ulang ini aman karena pipeline bersifat idempoten: extract menimpa file untuk rentang yang sama, dan load menghapus data lama di rentang itu sebelum mengisinya kembali, jadi menjalankan ulang rentang mana pun tidak membuat data dobel. Bila sebuah task gagal, misalnya karena API sedang bermasalah, Airflow mencobanya lagi hingga dua kali dengan jeda dua menit. Kalau tetap gagal, task sesudahnya tidak dijalankan, dan berkat transaksi tidak ada data yang masuk setengah jadi. Selain itu, setiap DAG hanya boleh punya satu run aktif (max_active_runs=1). DAG harian (07:00 WIB) dan bulanan (12:00 WIB, tanggal 5) dijadwalkan di jam berbeda dan menarik rentang yang tidak beririsan: harian = 3 hari terakhir, bulanan = bulan lalu.

### DAG bulanan: `monthly_edits_pipeline`

Pageviews API terbit setiap hari, sedangkan data edits Wikimedia terbit sebagai **snapshot bulanan**: data November baru tersedia di awal Desember. Akibatnya DAG harian (jendela 3 hari) hampir selalu mendapat edits kosong untuk hari-hari terbaru.

**Cara kerja**
- Jadwal: tanggal 5 setiap bulan, 12:00 WIB (`0 5 5 * *`, UTC).
- Rentang: satu bulan penuh sebelumnya (contoh run 5 Des → 1–30 Nov).
- Task: `extract_wiki --only edits` → `load_raw --only edits` →
  `dbt_seed` → `dbt_run` → `dbt_test`. Pageviews tidak disentuh.
- Idempoten: load menghapus lalu mengisi ulang rentang yang sama
  dalam satu transaksi, jadi aman dijalankan ulang.

**Trigger manual / backfill**

Selalu isi params `start` dan `end` (YYYY-MM-DD). Tanpa params, rentang
dihitung dari jadwal tanggal 5 terakhir, sehingga trigger sebelum
tanggal 5 akan menarik dua bulan lalu.

    airflow dags trigger monthly_edits_pipeline \
      --conf '{"start":"2026-11-01","end":"2026-11-30"}'

Argumen `--only {all,pageviews,edits}` (default `all`) ada di
`extract_wiki.py` dan `load_raw.py`. Saat dijalankan manual, pakai nilai
yang sama di kedua script, supaya load tidak menghapus tabel yang tidak
ikut di-extract.

---

## Model data

Star schema dengan satu bridge untuk relasi many-to-many peristiwa–artikel.

```
                 dim_date
                    │
dim_article ── fct_pageviews_daily   (1 artikel × 1 tanggal)
 (kategori)  ── fct_edits_daily      (1 artikel × 1 tanggal)
             ── bridge_event_article ── dim_event (jenis, tanggal)
             ── fct_event_impact     (1 peristiwa × 1 artikel)
```

| Tabel | Grain (1 baris = …) |
|---|---|
| `dim_date` | 1 tanggal |
| `dim_article` | 1 artikel |
| `dim_event` | 1 peristiwa |
| `bridge_event_article` | 1 pasangan peristiwa–artikel, dengan `role` utama/pendukung & `has_baseline` |
| `fct_pageviews_daily` | 1 artikel × 1 tanggal (date spine, hari kosong = 0) |
| `fct_edits_daily` | 1 artikel × 1 tanggal (date spine, hari kosong = 0) |
| `fct_event_impact` | 1 pasangan, berisi metrik PS1 & PS2 |

**Lapisan (= schema PostgreSQL):** `raw` (dimuat Python) + `ref` (seed) → `staging` (view dbt) → `mart` (tabel dbt, tempat transformasi utama).

### Definisi operasional

| Istilah | Definisi |
|---|---|
| Atensi | Pageviews harian pengguna manusia (`agent=user`), id.wikipedia |
| Baseline | Rata-rata harian **28 hari** sebelum tanggal mulai peristiwa |
| Jendela peristiwa | 7 hari sebelum tanggal mulai s.d. 7 hari setelah tanggal selesai |
| `spike_ratio` | Puncak pageviews di jendela ÷ baseline (hanya bila baseline lengkap) |
| `days_to_baseline` | Hari pertama setelah puncak dengan views ≤ baseline; NULL = tidak kembali normal sampai akhir periode |
| `peak_lag_days` | Tanggal puncak edit − tanggal puncak views (negatif = edit lebih dulu) |
| `role` | **utama** = pelaku/pokok berita; **pendukung** = konteks (instansi, partai, peristiwa induk) |
| `is_overlap` | Jendela peristiwa bertumpuk dengan peristiwa lain pada artikel yang sama |

### Kualitas data: test dbt

- **Generic:** `unique`, `not_null`, `accepted_values` (jenis peristiwa, kategori, role), `relationships` (pengganti foreign key antar tabel), dan `unique_combination` buatan sendiri (`dbt/tests/generic/`) untuk cek duplikat key gabungan di fact & bridge.
- **Singular** (`dbt/tests/`): rekonsiliasi total fact = total raw, baseline positif, dan tidak ada rasio tanpa baseline sah.

---

## Cara menjalankan

**Prasyarat:** Docker + Docker Compose, RAM ±4 GB, koneksi internet.

```bash
# 1. Clone
git clone https://github.com/zidanhw/wiki-attention-pipeline.git
cd wiki-attention-pipeline

# 2. Siapkan variabel lingkungan
cp .env.example .env
#    lalu isi .env:
#    - AIRFLOW_UID           -> hasil `id -u`
#    - POSTGRES_PASSWORD, AIRFLOW_ADMIN_PASSWORD
#    - AIRFLOW__CORE__FERNET_KEY -> perintah pembuatnya ada di .env.example
#    - WIKI_USER_AGENT       -> wajib berisi email kontak (aturan Wikimedia)

# 3. Nyalakan stack (pertama kali otomatis mem-build image ±7 menit)
docker compose up -d
```

Buka Airflow di **http://localhost:8080** (login sesuai `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` di `.env`).

### Pertama kali: isi riwayat dengan backfill (isi manual)

DAG dibuat dalam keadaan *paused*. Nyalakan DAG, lalu tarik seluruh periode penelitian sekali:

```bash
docker compose exec airflow-scheduler airflow dags unpause wiki_attention_pipeline
docker compose exec airflow-scheduler airflow dags unpause monthly_edits_pipeline

docker compose exec airflow-scheduler airflow dags trigger wiki_attention_pipeline \
  -c '{"start":"2024-09-22","end":"2026-10-31"}'
```

Alternatif lewat UI: **Trigger DAG w/ config**, lalu isi `start` dan `end`. Setelah backfill, run harian berjalan sendiri setiap 07:00 WIB, dan run bulanan setiap tanggal 5 pukul 12:00 WIB.

> `2024-09-22` = 28 hari sebelum peristiwa pertama, dibutuhkan untuk baseline.

### Memeriksa hasil

```bash
docker compose exec airflow-scheduler airflow dags list-runs -d wiki_attention_pipeline
docker compose exec airflow-scheduler airflow dags list-runs -d monthly_edits_pipeline
```

PostgreSQL dapat diakses dari host di `localhost:5433` (database `warehouse`), misalnya dengan DBeaver:

| Schema | Isi | Dibuat oleh |
|---|---|---|
| `raw` | `pageviews`, `edits` (salinan apa adanya dari API) | `load_raw.py` |
| `ref` | data referensi peristiwa, artikel & judul lama | `dbt seed` |
| `staging` | view `stg_*` | `dbt run` |
| `mart` | dim, fact, bridge | `dbt run` |

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d warehouse' <<'SQL'
select e.jenis_peristiwa, count(*) as pasangan
from mart.fct_event_impact f
join mart.dim_event e using (event_id)
group by 1;
SQL
```

### Dashboard

Metabase dimulai kosong; hubungkan ke database warehouse (host postgres, port 5432) lalu buat dashboard dari schema mart.
Metabase dipisah ke profile tersendiri. Matikan Airflow dulu:

```bash
docker compose stop airflow-webserver airflow-scheduler
docker compose --profile dashboard up -d metabase
```

### Menjalankan dbt manual

```bash
docker compose exec airflow-scheduler bash -c 'cd /opt/airflow/dbt && $DBT_BIN run'
docker compose exec airflow-scheduler bash -c 'cd /opt/airflow/dbt && $DBT_BIN test'
```

---

## Struktur repo

```
wiki-attention-pipeline/
├── dags/
│   ├── wiki_attention_pipeline.py    # DAG harian: jadwal, retry, params backfill
│   └── monthly_edits_pipeline.py     # DAG bulanan: edits bulan lalu (--only edits)
├── ingestion/
│   ├── extract_wiki.py               # Wikimedia API -> Parquet (--start --end --limit --only)
│   └── load_raw.py                   # Parquet -> raw.* (hapus+isi ulang dalam 1 transaksi, --only)
├── dbt/
│   ├── dbt_project.yml               # vars: periode ekstraksi/analisis, baseline 28, jendela 7
│   ├── seeds/                        # data referensi peristiwa, artikel & judul lama (kurasi manual)
│   ├── models/staging/               # 5 view: stg_pageviews, stg_edits, stg_articles, stg_events, stg_event_articles
│   ├── models/marts/                 # dim_date, dim_article, dim_event, bridge_event_article,
│   │                                 # fct_pageviews_daily, fct_edits_daily, fct_event_impact
│   └── tests/                        # 3 singular test + generic/unique_combination.sql
├── docker-init-scripts/postgres/     # membuat database airflow & warehouse
├── docker-compose.yml                # postgres + airflow (+ metabase via profile)
├── Dockerfile                        # Airflow 2.10.5 + library ingestion + dbt di venv terpisah
├── requirements.txt
├── .env.example                      # template variabel (secret asli tidak di-commit)
├── data/raw/                         # landing zone Parquet (tidak di-commit)
└── docs/
```

## Tools

| Komponen | Pilihan |
|---|---|
| Sumber | Wikimedia Analytics API |
| Orkestrasi | Apache Airflow 2.10.5 (LocalExecutor) |
| Penyimpanan sementara | Parquet |
| Data Warehouse | PostgreSQL 15 |
| Transformasi | dbt-core 1.9 + dbt-postgres |
| Deployment | Docker Compose |
| Dashboard | Metabase |

---

## Catatan

**Data edit terbit bulanan.** API edit bersumber dari snapshot bulanan, sehingga DAG harian hampir selalu mendapat edits kosong untuk hari terbaru. Ini ditangani DAG bulanan `monthly_edits_pipeline`, yang menarik ulang edits bulan lalu setiap tanggal 5. Data edits bulan berjalan baru lengkap setelah run itu.

**Artikel pindah judul.** Pageviews dicatat per judul, sedangkan riwayat edit ikut pindah ke judul baru. Lima artikel yang pernah diganti judulnya punya riwayat kunjungan terpotong. Judul lamanya dicatat di `dbt/seeds/ref_article_aliases.csv`; extract ikut menarik pageviews judul lama dengan `article_id` yang sama, **hanya sampai `valid_to`** (hari sebelum judul baru dipakai), lalu `fct_pageviews_daily` menjumlahkan views per artikel × tanggal. Redirect lain (alias, salah ketik) sengaja tidak dihitung agar definisi atensi sama untuk semua artikel. Hasilnya, +479 ribu kunjungan dipulihkan dan 3 pasangan tambahan memiliki baseline lengkap. *Menambah judul lama:* cukup tambah baris di seed, lalu jalankan backfill.

## Bukti pipeline & cadangan demo
Bukti DAG berjalan, uji idempoten, dan dashboard Metabase: [docs/BUKTI_DEMO.md](docs/BUKTI_DEMO.md)