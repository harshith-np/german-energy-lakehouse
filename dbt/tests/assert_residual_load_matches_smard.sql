-- SMARD publishes residual load itself. Load minus wind and solar must reproduce it, which
-- catches a mislabelled series or a shifted timestamp.
select hour_utc, residual_load_mwh, load_mwh - solar_mwh - wind_onshore_mwh - wind_offshore_mwh as ours
from {{ ref('fct_power_hourly') }}
where abs(load_mwh - solar_mwh - wind_onshore_mwh - wind_offshore_mwh - residual_load_mwh) > 1
