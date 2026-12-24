-- The market moved from hourly to 15-minute products on 1 October 2025. SMARD's hourly price is
-- the mean of the four quarters, so an hour can be positive overall yet contain negative quarters.
with quarters as (
    select
        date_trunc('hour', start_utc) as hour_utc,
        avg(value) as quarter_mean_eur_mwh,
        min(value) as quarter_min_eur_mwh,
        count(*) filter (where value < 0) as negative_quarters,
        count(*) as quarters
    from {{ ref('slv_smard_observations') }}
    where series = 'day_ahead_price' and resolution = 'quarterhour'
    group by 1
)

select
    o.start_utc as hour_utc,
    o.value as price_eur_mwh,
    o.value < 0 as is_negative_price,
    q.quarter_mean_eur_mwh,
    q.quarter_min_eur_mwh,
    case when q.quarters = 4 then q.negative_quarters end as negative_quarters
from {{ ref('slv_smard_observations') }} as o
left join quarters as q on q.hour_utc = o.start_utc
where o.series = 'day_ahead_price' and o.resolution = 'hour'
