-- Compares full calendar years with figures the Bundesnetzagentur published.
-- Years that are not fully loaded are skipped, so this checks nothing on the CI sample.
with yearly as (
    select
        year(date_local) as year,
        count(*) filter (where is_negative_price) as negative_price_hours,
        avg(price_eur_mwh) as avg_price_eur_mwh,
        100 * sum(renewable_mwh) / sum(generation_mwh) as renewable_share_pct,
        sum(generation_mwh) / 1e6 as generation_twh
    from {{ ref('fct_power_hourly') }}
    group by 1
    having count(generation_mwh) >= 8760 and count(price_eur_mwh) >= 8760
),

actuals as (
    unpivot (select year, * exclude (year) replace (
        cast(negative_price_hours as double) as negative_price_hours
    ) from yearly)
    on columns(* exclude (year)) into name metric value actual
)

select b.*, a.actual
from {{ ref('official_benchmarks') }} as b
inner join actuals as a using (year, metric)
where abs(a.actual - b.expected) > b.tolerance + 0.005
