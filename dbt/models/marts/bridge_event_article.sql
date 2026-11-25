-- Bridge: 1 baris = 1 pasangan peristiwa-artikel (many to many relation)
-- has_baseline = artikel sudah punya pageviews sejak awal jendela baseline
-- (28 hari sebelum peristiwa). Memakai first_view_date, bukan first_seen_date,
-- karena baseline mengukur views.
select
	ea.event_id,
	ea.article_id,
	ea.role,
	a.first_view_date <= e.tanggal_mulai - {{ var("baseline_days") }} as has_baseline
from {{ ref('stg_event_articles') }} ea
join {{ ref('stg_events') }} e using(event_id)
join {{ ref('dim_article') }} a using(article_id)
