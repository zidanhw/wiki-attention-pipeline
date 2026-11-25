-- Dimensi peristiwa: 1 baris = 1 peristiwa
select
	event_id,
	nama_peristiwa,
	jenis_peristiwa,
	tanggal_mulai,
	tanggal_selesai,
	link_sumber
from {{ ref('stg_events') }}
