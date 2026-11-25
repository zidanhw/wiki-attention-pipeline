-- Dimensi tanggal: 1 baris = 1 tanggal, dari awal ekstraksi s.d. akhir periode analisis
with days as (
	select generate_series(
		'{{ var("extract_start") }}'::date,
		'{{ var("analysis_end") }}'::date,
		interval '1 day'
	)::date as date
)
select
	date,
	extract(year from date)::int as year,
	extract(month from date)::int as month,
	to_char(date, 'YYYY-MM') as year_month,
	date_trunc('week', date)::date as week_start,
	extract(isodow from date)::int as day_of_week, --1 = Senin
	(date -'{{ var("analysis_start") }}'::date) + 1 as hari_ke_pemerintahan,
	date >='{{ var("analysis_start") }}'::date as is_analysis_period
from days
