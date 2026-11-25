-- Grain fct_event_impact harus 1 peristiwa x 1 artikel, dan jumlahnya = bridge (92)
select 'duplikat' as masalah, event_id, article_id
from {{ ref('fct_event_impact') }}
group by event_id, article_id
having count(*) > 1
union all
select 'jumlah tidak sama dengan bridge', null, null
where (select count(*) from {{ ref('fct_event_impact') }})
   <> (select count(*) from {{ ref('bridge_event_article') }})

