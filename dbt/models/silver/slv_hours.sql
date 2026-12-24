-- Every hour between the first and last SMARD value, so gaps show up as nulls, not lost rows.
with bounds as (
    select min(start_utc) as first_hour, max(start_utc) as last_hour
    from {{ ref('slv_smard_observations') }}
    where resolution = 'hour'
),

hours as (
    select unnest(generate_series(first_hour, last_hour, interval 1 hour)) as hour_utc
    from bounds
)

select
    hour_utc,
    {{ to_berlin('hour_utc') }} as hour_local,
    cast({{ to_berlin('hour_utc') }} as date) as date_local,
    cast(date_trunc('month', {{ to_berlin('hour_utc') }}) as date) as month_local,
    cast(extract(hour from {{ to_berlin('hour_utc') }}) as integer) as hour_of_day_local
from hours
