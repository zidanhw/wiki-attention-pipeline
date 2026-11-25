-- Staging: daftar artikel hasil kurasi (seed)
select
	article_id,
	title,
	article_category
from {{ ref('ref_articles') }}
