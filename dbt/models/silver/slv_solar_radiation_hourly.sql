-- DWD sums radiation over hours of true solar time, so each interval ends at an odd UTC minute
-- (for example 11:28). Each sum is split over the two UTC hours it overlaps, in proportion to the
-- overlap, to line up with SMARD's clock hours. J/cm2 per hour * 10000 / 3600 = mean W/m2.
with latest as (
    select
        lpad(stations_id, 5, '0') as station_id,
        strptime(mess_datum, '%Y%m%d%H:%M') as interval_end_utc,
        {{ dwd_number('fg_lberg') }} as radiation_j_cm2
    from {{ ref('brz_dwd_solar') }}
    qualify row_number() over (
        partition by stations_id, mess_datum order by ingested_at desc
    ) = 1
),

located as (
    select
        *,
        date_trunc('hour', interval_end_utc) as end_hour_utc,
        extract(minute from interval_end_utc) / 60.0 as end_hour_overlap
    from latest
    where radiation_j_cm2 is not null
),

pieces as (
    select station_id, end_hour_utc as hour_utc, end_hour_overlap as overlap, radiation_j_cm2
    from located
    union all
    select station_id, end_hour_utc - interval 1 hour, 1 - end_hour_overlap, radiation_j_cm2
    from located
)

-- Dividing by the covered share keeps hours next to a gap unbiased; hours mostly missing drop out.
select
    station_id,
    hour_utc,
    sum(radiation_j_cm2 * overlap) / sum(overlap) * 10000 / 3600 as global_radiation_w_m2
from pieces
group by 1, 2
having sum(overlap) >= 0.5
