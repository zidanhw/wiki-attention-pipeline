-- Fact harian: 1 baris = 1 artikel x 1 tanggal. Hari tanpa edit diisi 0.
with kerangka_tanggal as (
	select a.article_id, d.date
	from {{ ref('dim_article') }} a
	join {{ ref('dim_date') }} d 
	  on d.date >= a.first_seen_date
)
select
	k.article_id,
	k.date,
	coalesce(e.edits, 0) as edits,
	coalesce(e.net_bytes, 0) as net_bytes,
	coalesce(e.abs_bytes, 0) as abs_bytes
from kerangka_tanggal k
left join {{ ref('stg_edits') }} e using (article_id, date)
