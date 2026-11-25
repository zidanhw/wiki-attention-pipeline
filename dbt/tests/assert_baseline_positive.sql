-- Pasangan yang ditandai punya baseline harus benar-benar punya views di masa baseline.
-- (Mencegah kasus baseline = 0 yang membuat spike_ratio kosong.)
select event_id, article_id, baseline_views
from {{ ref('fct_event_impact') }}
where has_baseline
  and coalesce(baseline_views, 0) = 0

