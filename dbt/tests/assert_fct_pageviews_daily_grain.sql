-- Grain fct_pageviews_daily harus 1 artikel x 1 tanggal.
-- Test LULUS kalau query ini mengembalikan 0 baris (tidak ada duplikat).
select article_id, date, count(*) as jumlah
from {{ ref('fct_pageviews_daily') }}
group by article_id, date
having count(*) > 1

