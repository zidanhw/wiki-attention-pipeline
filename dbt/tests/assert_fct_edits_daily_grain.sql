-- Grain fct_edits_daily harus 1 artikel x 1 tanggal.
select article_id, date, count(*) as jumlah
from {{ ref('fct_edits_daily') }}
group by article_id, date
having count(*) > 1

