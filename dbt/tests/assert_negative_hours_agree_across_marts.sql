-- The dashboard shows these marts side by side, so they must count the same hours.
with totals as (
    select
        (select sum(negative_price_hours) from {{ ref('agg_power_monthly') }}) as monthly,
        (select sum(negative_price_hours) from {{ ref('agg_power_daily') }}) as daily,
        (select sum(negative_price_hours) from {{ ref('agg_negative_prices_by_hour') }}) as by_hour
)

select * from totals where monthly <> daily or monthly <> by_hour
