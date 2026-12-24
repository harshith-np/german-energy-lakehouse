select
    h.month_local,
    g.technology,
    g.is_renewable,
    sum(g.generation_mwh) as generation_mwh
from {{ ref('slv_generation_hourly') }} as g
inner join {{ ref('slv_hours') }} as h using (hour_utc)
group by all
