-- Fact turunan: 1 baris = 1 pasangan peristiwa x artikel.
-- Menjawab PS1 (atensi pembaca) dan PS2 (aktivitas penyuntingan).
--
-- Jendela waktu (relatif terhadap peristiwa):
--   baseline : 28 hari SEBELUM tanggal_mulai            -> kondisi normal
--   jendela  : tanggal_mulai - 7  s.d.  tanggal_selesai + 7  -> masa peristiwa
--   sebelum  : 7 hari sebelum tanggal_mulai
--   sesudah  : 7 hari sesudah tanggal_selesai

with pairs as (
    select
        b.event_id,
        b.article_id,
        b.role,
        b.has_baseline,
        e.tanggal_mulai as event_date,
        e.tanggal_selesai as event_end,
        e.tanggal_mulai - {{ var("window_days") }} as window_start,
        e.tanggal_selesai + {{ var("window_days") }} as window_end,
        e.tanggal_mulai - {{ var("baseline_days") }} as baseline_start,
        e.tanggal_mulai - 1 as baseline_end
    from {{ ref('bridge_event_article') }} b
    join {{ ref('dim_event') }} e using (event_id)
),

-- views + edits per artikel per hari dalam satu tabel
daily as (
    select p.article_id, p.date, p.views, e.edits
    from {{ ref('fct_pageviews_daily') }} p
    join {{ ref('fct_edits_daily') }} e using (article_id, date)
),

-- kondisi normal: rata-rata 28 hari sebelum peristiwa
baseline as (
    select
        pr.event_id, pr.article_id,
        avg(d.views) as baseline_views,
        avg(d.edits) as baseline_edits
    from pairs pr
    join daily d
        on d.article_id = pr.article_id
        and d.date between pr.baseline_start and pr.baseline_end
    group by pr.event_id, pr.article_id
),

-- semua hari di dalam jendela, diberi peringkat: hari dengan views/edit tertinggi = 1
window_days as (
    select
        pr.event_id, pr.article_id, pr.event_date, pr.event_end,
        d.date, d.views, d.edits,
        row_number() over (partition by pr.event_id, pr.article_id order by d.views desc, d.date) as rank_views,
        row_number() over (partition by pr.event_id, pr.article_id order by d.edits desc, d.date) as rank_edits
    from pairs pr
    join daily d
        on d.article_id = pr.article_id
        and d.date between pr.window_start and pr.window_end
),

window_summary as (
    select
        event_id, article_id,
        max(views)                                  as peak_views,
        max(date) filter (where rank_views = 1)     as peak_views_date,
        sum(views)                                  as total_views_window,
        avg(views) filter (where date < event_date) as avg_views_before_7d,
        avg(views) filter (where date > event_end)  as avg_views_after_7d,
        max(edits)                                  as peak_edits,
        max(date) filter (where rank_edits = 1 and edits > 0)     as peak_edits_date,
        sum(edits)                                  as total_edits_window,
        avg(edits)                                  as avg_edits_window
    from window_days
    group by event_id, article_id
),

-- berapa hari setelah puncak sampai views kembali <= baseline
recovery as (
    select 
        pr.event_id, pr.article_id,
        min(d.date) - ws.peak_views_date as days_to_baseline
    from pairs pr
    join window_summary ws using (event_id, article_id)
    join baseline bl using (event_id, article_id)
    join daily d
        on d.article_id = pr.article_id
        and d.date > ws.peak_views_date
        and d.views <= bl.baseline_views
    where pr.has_baseline
    group by pr.event_id, pr.article_id, ws.peak_views_date
),

-- apakah jendela pasangan ini bertumpuk dengan peristiwa lain untuk artikel yang sama
overlap as (
    select
        a.event_id, a.article_id,
        bool_or(b.event_id is not null) as is_overlap
    from pairs a
    left join pairs b
        on b.article_id = a.article_id
        and b.event_id <> a.event_id
        and b.window_start <= a.window_end
        and b.window_end >= a.window_start
    group by a.event_id, a.article_id
)

select
    -- identitas
    pr.event_id,
    pr.article_id,
    pr.event_date,
    pr.role,

    -- baseline (hanya bermakna bila artikel sudah ada 28 hari sebelum peristiwa)
    case when pr.has_baseline then round(bl.baseline_views, 2) end as baseline_views,
    case when pr.has_baseline then round(bl.baseline_edits, 3) end as baseline_edits,

    -- PS1: atensi pembaca
    ws.peak_views,
    ws.peak_views_date,
    ws.total_views_window,
    case when pr.has_baseline
         then round(ws.peak_views / nullif(bl.baseline_views, 0), 2) end as spike_ratio,
    rc.days_to_baseline,
    round(ws.avg_views_before_7d, 2)                                     as avg_views_before_7d,
    round(ws.avg_views_after_7d, 2)                                      as avg_views_after_7d,

    -- PS2: aktivitas penyuntingan
    ws.peak_edits,
    ws.peak_edits_date,
    ws.total_edits_window,
    round(ws.avg_edits_window, 3)                                        as avg_edits_window,
    case when pr.has_baseline and bl.baseline_edits > 0
         then round(ws.peak_edits / bl.baseline_edits, 2) end            as edit_spike_ratio,
    coalesce(ws.total_edits_window, 0) > 0                               as has_edit_in_window,
    ws.peak_edits_date - ws.peak_views_date                              as peak_lag_days, --negatif = edit lebih dulu

    -- flag
    pr.has_baseline,
    coalesce(ov.is_overlap, false)                                       as is_overlap
from pairs pr
left join baseline       bl using (event_id, article_id)
left join window_summary ws using (event_id, article_id)
left join recovery       rc using (event_id, article_id)
left join overlap        ov using (event_id, article_id)