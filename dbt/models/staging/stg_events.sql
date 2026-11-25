-- Staging: kalender peristiwa hasil kurasi (seed)
select
	event_id,
	nama_peristiwa,
	jenis as jenis_peristiwa,
	tanggal_mulai::date as tanggal_mulai,
	tanggal_selesai::date as tanggal_selesai,
	link_sumber
from {{ ref('ref_events') }}
