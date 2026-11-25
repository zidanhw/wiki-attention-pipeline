-- Staging: rapikan ringan data mentah pageviews (tanpa join, tanpa logika bisnis)
select
	article_id,
	date,
	views::integer as views
from {{ source('raw','pageviews') }}
