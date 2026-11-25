-- Staging: pasangan peristiwa-artikel hasil kurasi (seed)
select
	event_id,
	article_id,
	role
from {{ ref('ref_event_articles') }}
