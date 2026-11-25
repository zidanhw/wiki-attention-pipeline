-- Dimensi artikel: 1 baris = 1 artikel
-- first_seen_date = hari pertama artikel punya pageviews atau edit
-- first_view_date = hari pertama artikel punya pageviews di judul ini
-- (dipakai untuk has_baseline). Bisa lebih lambat dari first_seen_date bila
-- artikel dipindah/diganti judul: riwayat edit ikut pindah, pageviews tidak.
with first_view as (
    select article_id, min(date) as first_view_date
    from {{ ref('stg_pageviews') }}
    group by article_id
),
first_edit as (
    select article_id, min(date) as first_edit_date
    from {{ ref('stg_edits') }}
    group by article_id
)
select
    a.article_id,
    a.title,
    a.article_category,
    least(v.first_view_date, e.first_edit_date)                      as first_seen_date,
    v.first_view_date,
    least(v.first_view_date, e.first_edit_date)
        > '{{ var("extract_start") }}'::date                          as created_in_period
from {{ ref('stg_articles') }} a
left join first_view v using (article_id)
left join first_edit e using (article_id)
