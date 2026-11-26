-- Rekonsiliasi: mengisi hari kosong dengan 0 tidak boleh mengubah TOTAL.
-- Total views & edits di fact harus sama persis dengan total di raw.
with f as (
    select
        (select sum(views) from {{ ref('fct_pageviews_daily') }}) as views,
        (select sum(edits) from {{ ref('fct_edits_daily') }})     as edits
),
r as (
    select
        (select sum(views) from {{ source('raw', 'pageviews') }} where date between '{{ var("extract_start") }}'::date and '{{ var("analysis_end") }}'::date) as views,
        (select sum(edits) from {{ source('raw', 'edits') }} where date between '{{ var("extract_start") }}'::date and '{{ var("analysis_end") }}'::date) as edits
)
select f.views as fact_views, r.views as raw_views, f.edits as fact_edits, r.edits as raw_edits
from f, r
where f.views <> r.views or f.edits <> r.edits

