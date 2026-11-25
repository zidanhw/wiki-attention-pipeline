-- Staging: rapikan ringan data mentah edits & perubahan byte (tanpa join, tanpa logika bisnis)
select
	article_id,
	date,
	edits::integer as edits,
	net_bytes::bigint as net_bytes,
	abs_bytes::bigint as abs_bytes
from {{ source('raw', 'edits') }}
