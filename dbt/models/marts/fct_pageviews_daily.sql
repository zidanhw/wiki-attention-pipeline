-- Fact harian: 1 baris = 1 artikel x 1 tanggal.
-- API tidak mengirim hari dengan 0 views -> dibuat kerangka tanggal
-- (semua tanggal sejak artikel ada), lalu hari yang tidak ada datanya diisi 0.
with kerangka_tanggal as (
	select a.article_id, d.date
	from {{ ref('dim_article') }} a
	join {{ ref('dim_date') }} d
	  on d.date >= a.first_seen_date
)
select
	k.article_id,
	k.date,
	coalesce(p.views, 0) as views
from kerangka_tanggal k
left join {{ ref('stg_pageviews') }} p using (article_id, date)
