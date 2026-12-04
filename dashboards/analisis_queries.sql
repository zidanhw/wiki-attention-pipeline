-- =====================================================================
-- analisis_queries.sql
-- Query analisis di balik dashboard Metabase (collection "Wiki Attention")
-- Database: warehouse · skema: mart
--
-- Filter baku:
--   * Perbandingan per jenis peristiwa memakai artikel utama
--     (role = 'utama') dan tanpa peristiwa bertumpuk (NOT is_overlap).
--   * Metrik rasio/hari/sebelum-sesudah membutuhkan baseline
--     (has_baseline). Angka absolut (total views, edit) tidak.
--   * Median = PERCENTILE_CONT(0.5); n = jumlah pasangan peristiwa-artikel.
--
-- Bagian dengan tanda [diverifikasi 4 Des 2026] sudah dijalankan dan
-- hasilnya cocok dengan angka di slide. Bagian lain adalah query di balik
-- kartu dashboard; angka yang diharapkan dicantumkan di komentar.
-- =====================================================================


-- ---------------------------------------------------------------------
-- PS1 · PEMBACA
-- ---------------------------------------------------------------------

-- PS1-1  Lonjakan & lama bertahan per jenis peristiwa  [diverifikasi 4 Des 2026]
-- Harapan: pernyataan 5 / 63,8 / 9 · reshuffle 15 / 59,5 / 25 (4 belum kembali)
--          kebijakan 9 / 3,2 / 12 · demonstrasi 9 / 2,7 / 4
-- Catatan: median hari mengabaikan NULL (pasangan yang belum kembali ke baseline).
SELECT e.jenis_peristiwa,
       COUNT(*)                                                                        AS n,
       ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.spike_ratio)::numeric, 1)    AS median_spike,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.days_to_baseline)                  AS median_hari,
       COUNT(*) FILTER (WHERE f.days_to_baseline IS NULL)                               AS belum_kembali
FROM mart.fct_event_impact f
JOIN mart.dim_event e USING (event_id)
WHERE f.role = 'utama' AND NOT f.is_overlap AND f.has_baseline
GROUP BY 1
ORDER BY 3 DESC;


-- PS1-2  Median total pageviews selama jendela peristiwa (15 hari)
-- Tanpa syarat baseline (tidak membagi), sehingga n lebih besar.
-- Harapan: reshuffle 99.899 (16) · pernyataan 50.596 (5)
--          demonstrasi 5.582 (11) · kebijakan 5.229 (10)
SELECT e.jenis_peristiwa,
       COUNT(*)                                                                AS n,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.total_views_window)       AS median_total_views
FROM mart.fct_event_impact f
JOIN mart.dim_event e USING (event_id)
WHERE f.role = 'utama' AND NOT f.is_overlap
GROUP BY 1
ORDER BY 3 DESC;


-- PS1-3  Rata-rata views harian 7 hari sebelum vs sesudah peristiwa
-- Harapan: reshuffle 348 → 4.672 · pernyataan 582 → 3.382
--          kebijakan 244 → 410 · demonstrasi 243 → 284
SELECT e.jenis_peristiwa,
       COUNT(*)                                                                          AS n,
       ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.avg_views_before_7d)::numeric) AS median_sebelum,
       ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.avg_views_after_7d)::numeric)  AS median_sesudah
FROM mart.fct_event_impact f
JOIN mart.dim_event e USING (event_id)
WHERE f.role = 'utama' AND NOT f.is_overlap AND f.has_baseline
GROUP BY 1
ORDER BY 4 DESC;


-- PS1-4  Lonjakan menurut kategori artikel dan role  [diverifikasi 4 Des 2026]
-- Harapan (utama):     tokoh 52,6 (24) · peristiwa 19 (2) · isu 8 (7) · instansi/partai 2,8 (5)
-- Harapan (pendukung): tokoh 7,6 (7) · instansi/partai 4,9 (22) · isu 2,5 (1)
SELECT f.role,
       a.article_category                                                              AS kategori_artikel,
       COUNT(*)                                                                        AS n,
       ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.spike_ratio)::numeric, 1)    AS median_spike_ratio,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.total_views_window)                AS median_total_views
FROM mart.fct_event_impact f
JOIN mart.dim_article a USING (article_id)
WHERE NOT f.is_overlap AND f.has_baseline
GROUP BY 1, 2
ORDER BY 1 DESC, 4 DESC;


-- PS1-5  Contoh rasio ≠ jumlah pembaca  [diverifikasi 4 Des 2026]
-- Harapan: Miftah EV003 94,2× / 359.345 views · Jumhur EV025 1.500,2× / 74.495 views
SELECT f.event_id,
       a.title,
       f.role,
       ROUND(f.spike_ratio::numeric, 1) AS spike_ratio,
       f.total_views_window
FROM mart.fct_event_impact f
JOIN mart.dim_article a USING (article_id)
WHERE a.title ILIKE '%Miftah%' OR a.title ILIKE '%Jumhur%';


-- ---------------------------------------------------------------------
-- DASHBOARD UTAMA
-- ---------------------------------------------------------------------

-- D-1  Top 10 lonjakan pageviews (semua pasangan berbaseline)
-- Harapan: Purbaya (2 pasangan, bertumpuk) teratas, lalu Suyudi ±3.265×,
--          Jumhur ±1.500×, ... Yusuf Jauhari ±112×
SELECT a.title                              AS artikel,
       e.nama_peristiwa                     AS peristiwa,
       e.jenis_peristiwa,
       f.role,
       f.is_overlap                         AS bertumpuk,
       ROUND(f.spike_ratio::numeric, 1)     AS lonjakan_x,
       f.peak_views                         AS views_hari_puncak
FROM mart.fct_event_impact f
JOIN mart.dim_article a USING (article_id)
JOIN mart.dim_event   e USING (event_id)
WHERE f.has_baseline
ORDER BY f.spike_ratio DESC
LIMIT 10;


-- D-2  Contoh pola harian: Suyudi Ario Seto (Kapolri baru, 1 Okt 2026)
-- Harapan: puncak ±357.712 views pada 1 Okt 2026, lalu turun bertahap
SELECT p.date   AS tanggal,
       p.views  AS pageviews
FROM mart.fct_pageviews_daily p
JOIN mart.dim_article a USING (article_id)
WHERE a.title ILIKE '%Suyudi%'
  AND p.date BETWEEN DATE '2026-09-03' AND DATE '2026-10-31'
ORDER BY p.date;


-- ---------------------------------------------------------------------
-- PS2 · PENYUNTING
-- ---------------------------------------------------------------------

-- PS2-1  Artikel yang disunting & median jumlah edit selama jendela  [diverifikasi 4 Des 2026]
-- Harapan: reshuffle 16 / 100% / 30 · pernyataan 5 / 100% / 19
--          demonstrasi 11 / 82% / 8 · kebijakan 10 / 80% / 3
SELECT e.jenis_peristiwa,
       COUNT(*)                                                                AS n,
       ROUND(100.0 * AVG(f.has_edit_in_window::int))                           AS pct_disunting,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.total_edits_window)       AS median_edit
FROM mart.fct_event_impact f
JOIN mart.dim_event e USING (event_id)
WHERE f.role = 'utama' AND NOT f.is_overlap
GROUP BY 1
ORDER BY 4 DESC;


-- PS2-2  Urutan puncak edit vs puncak pageviews
-- Harapan: edit lebih dulu 12 · hari yang sama 14 · edit menyusul 12 (total 38)
SELECT CASE
         WHEN f.peak_edits_date <  f.peak_views_date THEN '1. Edit lebih dulu'
         WHEN f.peak_edits_date =  f.peak_views_date THEN '2. Hari yang sama'
         ELSE                                             '3. Edit menyusul'
       END       AS urutan_puncak,
       COUNT(*)  AS jumlah_pasangan
FROM mart.fct_event_impact f
WHERE f.role = 'utama' AND NOT f.is_overlap
  AND f.peak_edits_date IS NOT NULL
GROUP BY 1
ORDER BY 1;


-- PS2-3  Sebaran jarak puncak edit terhadap puncak kunjungan  [diverifikasi 4 Des 2026]
-- Harapan: ≤H−2 5 · H−1 7 · H 14 · H+1 3 · ≥H+2 9 → 24 dari 38 dalam ±1 hari
SELECT CASE
         WHEN d <= -2 THEN '1. <= H-2'
         WHEN d = -1  THEN '2. H-1'
         WHEN d = 0   THEN '3. H'
         WHEN d = 1   THEN '4. H+1'
         ELSE              '5. >= H+2'
       END       AS lag,
       COUNT(*)  AS jumlah
FROM (
  SELECT (f.peak_edits_date - f.peak_views_date) AS d
  FROM mart.fct_event_impact f
  WHERE f.role = 'utama' AND NOT f.is_overlap
    AND f.peak_edits_date IS NOT NULL
) x
GROUP BY 1
ORDER BY 1;


-- ---------------------------------------------------------------------
-- UJI IDEMPOTEN (lihat docs/BUKTI_DEMO.md)
-- ---------------------------------------------------------------------

-- I-1  Jumlah baris per tabel (jalankan sebelum & sesudah run ulang)  [diverifikasi 4 Des 2026]
-- Hasil 4 Des 2026 (sebelum = sesudah):
--   raw.pageviews 42.238 · raw.edits 2.536 · fct_pageviews_daily 40.388
--   fct_edits_daily 40.388 · fct_event_impact 92
SELECT 'raw.pageviews' AS tabel, COUNT(*) FROM raw.pageviews
UNION ALL SELECT 'raw.edits',                COUNT(*) FROM raw.edits
UNION ALL SELECT 'mart.fct_pageviews_daily', COUNT(*) FROM mart.fct_pageviews_daily
UNION ALL SELECT 'mart.fct_edits_daily',     COUNT(*) FROM mart.fct_edits_daily
UNION ALL SELECT 'mart.fct_event_impact',    COUNT(*) FROM mart.fct_event_impact;


-- I-2  Cek duplikat key pada fact harian  [diverifikasi 4 Des 2026]
-- Harapan: 0 baris
SELECT article_id, date, COUNT(*)
FROM mart.fct_pageviews_daily
GROUP BY 1, 2
HAVING COUNT(*) > 1;
