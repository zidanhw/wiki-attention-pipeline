-- =====================================================================
-- analisis_queries.sql
-- Query analisis di balik dashboard Metabase (collection "Wiki Attention")
-- Database: warehouse · skema: mart
-- =====================================================================


-- ---------------------------------------------------------------------
-- PS1 · PEMBACA
-- ---------------------------------------------------------------------

-- PS1-1  Lonjakan & lama bertahan per jenis peristiwa  [diverifikasi 4 Des 2026]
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
SELECT e.jenis_peristiwa,
       COUNT(*)                                                                AS n,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.total_views_window)       AS median_total_views
FROM mart.fct_event_impact f
JOIN mart.dim_event e USING (event_id)
WHERE f.role = 'utama' AND NOT f.is_overlap
GROUP BY 1
ORDER BY 3 DESC;


-- PS1-3  Rata-rata views harian 7 hari sebelum vs sesudah peristiwa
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
SELECT 'raw.pageviews' AS tabel, COUNT(*) FROM raw.pageviews
UNION ALL SELECT 'raw.edits',                COUNT(*) FROM raw.edits
UNION ALL SELECT 'mart.fct_pageviews_daily', COUNT(*) FROM mart.fct_pageviews_daily
UNION ALL SELECT 'mart.fct_edits_daily',     COUNT(*) FROM mart.fct_edits_daily
UNION ALL SELECT 'mart.fct_event_impact',    COUNT(*) FROM mart.fct_event_impact;


-- I-2  Cek duplikat key pada fact harian  [diverifikasi 4 Des 2026]
SELECT article_id, date, COUNT(*)
FROM mart.fct_pageviews_daily
GROUP BY 1, 2
HAVING COUNT(*) > 1;
