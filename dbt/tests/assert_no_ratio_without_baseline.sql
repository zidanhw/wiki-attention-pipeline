-- Aturan desain: pasangan tanpa baseline tidak boleh punya rasio lonjakan / hari-ke-baseline
select event_id, article_id
from {{ ref('fct_event_impact') }}
where not has_baseline
  and (spike_ratio is not null or days_to_baseline is not null or edit_spike_ratio is not null)

