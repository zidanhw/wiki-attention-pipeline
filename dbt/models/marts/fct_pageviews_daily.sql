-- Fact harian: 1 baris = 1 artikel x 1 tanggal.
-- API tidak mengirim hari dengan 0 views -> dibuat kerangka tanggal
-- (semua tanggal sejak artikel ada), lalu hari yang tidak ada datanya diisi 0.
-- Artikel yang pindah judul punya baris dari judul lama (ref_article_aliases)
-- dengan article_id yang sama -> views dijumlahkan per artikel x tanggal.
with kerangka_tanggal as (
        select a.article_id, d.date
        from {{ ref('dim_article') }} a
        join {{ ref('dim_date') }} d
          on d.date >= a.first_seen_date
),
views_harian as (
        select article_id, date, sum(views) as views
        from {{ ref('stg_pageviews') }}
        group by article_id, date
)
select
        k.article_id,
        k.date,
        coalesce(p.views, 0) as views
from kerangka_tanggal k
left join views_harian p using (article_id, date)
