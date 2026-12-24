select
    date_local,
    {{ power_aggregates() }}
from {{ ref('fct_power_hourly') }}
group by date_local
