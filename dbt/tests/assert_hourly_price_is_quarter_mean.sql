select hour_utc, price_eur_mwh, quarter_mean_eur_mwh
from {{ ref('slv_day_ahead_prices_hourly') }}
where abs(price_eur_mwh - quarter_mean_eur_mwh) > 0.011
