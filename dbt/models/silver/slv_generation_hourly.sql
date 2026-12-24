-- One row per hour and technology. MWh is null when SMARD has not published the value,
-- and 0 once a technology has been retired (nuclear, 15 April 2023).
select
    h.hour_utc,
    s.series as technology,
    s.is_renewable,
    coalesce(
        o.value,
        case when h.date_local >= s.retired_on then 0 end
    ) as generation_mwh
from {{ ref('slv_hours') }} as h
cross join {{ ref('smard_series') }} as s
left join {{ ref('slv_smard_observations') }} as o
    on o.start_utc = h.hour_utc
    and o.series = s.series
    and o.resolution = 'hour'
where s.category = 'generation'
