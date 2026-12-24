{# Shared by the daily and monthly marts, so both define every metric the same way. #}
{% macro power_aggregates() %}
    count(*) as hours,
    count(generation_mwh) as generation_hours,
    count(price_eur_mwh) as price_hours,
    sum(generation_mwh) as generation_mwh,
    sum(renewable_mwh) as renewable_mwh,
    sum(load_mwh) filter (where renewable_mwh is not null) as load_mwh,
    sum(renewable_mwh) / nullif(sum(generation_mwh), 0) as renewable_share_of_generation,
    sum(renewable_mwh) filter (where load_mwh is not null)
        / nullif(sum(load_mwh) filter (where renewable_mwh is not null), 0)
        as renewable_share_of_load,
    avg(price_eur_mwh) as avg_price_eur_mwh,
    min(price_eur_mwh) as min_price_eur_mwh,
    max(price_eur_mwh) as max_price_eur_mwh,
    count(*) filter (where is_negative_price) as negative_price_hours,
    sum(negative_quarters) / 4.0 as negative_price_hours_quarterly,
    -- Revenue-weighted price solar plants earn, and the energy it is weighted by.
    sum(price_eur_mwh * solar_mwh) as solar_value_eur,
    sum(solar_mwh) filter (where price_eur_mwh is not null) as solar_priced_mwh,
    avg(wind_speed_ms) as avg_wind_speed_ms,
    avg(temperature_c) as avg_temperature_c,
    avg(global_radiation_w_m2) as avg_global_radiation_w_m2
{% endmacro %}
