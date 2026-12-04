# Bukti Pipeline Berjalan (cadangan demo)

Dokumen ini menunjukkan bahwa pipeline berjalan otomatis, idempoten, dan hasilnya tampil di Metabase.
Dipakai sebagai cadangan bila demo langsung tidak berjalan lancar.

Diambil pada: 4 Desember 2026

---

## 1. DAG Airflow berjalan harian

DAG `wiki_attention_pipeline` dijadwalkan `@daily` pukul 07:00 WIB dan berisi 5 task: `extract_wiki → load_raw → dbt_seed → dbt_run → dbt_test`.

**Grid & Graph**: riwayat run (kiri) sukses semua; satu run lengkap (kanan) dengan kelima task berstatus success.

![Airflow grid dan graph](bukti/01_02_airflow_dag.png)

**Run terjadwal 3 Des 2026**: run bertipe *scheduled* (dipicu jadwal, bukan manual), selesai dalam 6 menit 59 detik.

![Detail run terjadwal](bukti/01b_airflow_run_scheduled.png)

**Log `dbt_test`** (run ulang, Try 2): seluruh 35 test lulus (32 generic + 3 singular).

![Log dbt test](bukti/03_dbt_test_pass.png)

> Run 1–2 Des tidak ada karena mesin mati; DAG memakai `catchup=False` sehingga setelah menyala hanya interval terakhir yang dijalankan. Tanggal terlewat bisa diisi aman dengan `airflow dags backfill` karena pipeline idempoten.

---

## 2. Pipeline idempoten

Uji: run 3 Des 2026 yang sudah sukses dijalankan ulang (*Clear existing tasks* di Airflow), lalu jumlah baris dibandingkan sebelum dan sesudah.

| Tabel | Sebelum | Sesudah |
|---|---|---|
| raw.pageviews | 42.238 | 42.238 |
| raw.edits | 2.536 | 2.536 |
| mart.fct_pageviews_daily | 40.388 | 40.388 |
| mart.fct_edits_daily | 40.388 | 40.388 |
| mart.fct_event_impact | 92 | 92 |

Count sesudah diambil pukul 18:35 WIB, setelah run ulang selesai (18:26:48). Jumlah baris sama persis → run ulang tidak menggandakan data.
Cek duplikat key (`article_id`, `date`) pada `mart.fct_pageviews_daily` mengembalikan **0 baris**.

Catatan: raw bertambah setiap hari mengikuti data terbaru dari API, sedangkan mart dibatasi pada periode analisis (20 Okt 2024 – 31 Okt 2026) sehingga hasil analisis tetap stabil.

![Jumlah baris sebelum run ulang](bukti/04_count_sebelum.png)

**Run ulang**: run 3 Des dijalankan ulang pukul 18:23–18:26 WIB (Try 2), status success.

![Run ulang di Airflow sukses](bukti/05_airflow_rerun.png)

**Log `dbt_run` saat run ulang**: tabel dibangun ulang dengan isi yang sama (`fct_pageviews_daily` dan `fct_edits_daily` SELECT 40388, `fct_event_impact` SELECT 92).

![Log dbt run](bukti/05b_dbt_run_log.png)

**Log `dbt_seed` saat run ulang**: seed dimuat ulang (57 artikel, 35 peristiwa, 92 pasangan, 5 alias), bukan ditambahkan.

![Log dbt seed](bukti/05c_dbt_seed_log.png)

![Jumlah baris sesudah run ulang + cek duplikat](bukti/06_count_sesudah.png)

---

## 3. Dashboard Metabase

**Dashboard utama**: Top 10 lonjakan pageviews dan contoh pola harian (Suyudi Ario Seto, Kapolri baru 1 Okt 2026).

![Dashboard utama](bukti/07_metabase_dashboard.png)

**PS1 · Pembaca**: median lonjakan dan total pageviews per jenis peristiwa.

![PS1 lonjakan dan total views](bukti/08_metabase_ps1_a.png)

**PS1 · Pembaca**: lama kembali normal dan rata-rata views 7 hari sebelum vs sesudah.

![PS1 lama bertahan dan sebelum-sesudah](bukti/08_metabase_ps1_b.png)

**PS1 · Pembaca**: lonjakan menurut kategori artikel dan role.

![PS1 kategori dan role](bukti/08_metabase_ps1_c.png)

**PS2 · Penyunting**: jumlah edit selama jendela peristiwa dan urutan puncak edit vs pageviews.

![PS2 penyunting](bukti/09_metabase_ps2.png)

Query di balik dashboard: [`dashboards/analisis_queries.sql`](../dashboards/analisis_queries.sql).
