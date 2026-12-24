-- One row per series and interval, keeping the latest version SMARD published.
with ranked as (
    select
        *,
        row_number() over (
            partition by filter_id, region, resolution, ts_ms
            order by ingested_at desc
        ) as version_rank
    from {{ ref('brz_smard') }}
)

select
    s.series,
    s.category,
    s.is_renewable,
    r.resolution,
    epoch_ms(r.ts_ms) as start_utc,
    r.value
from ranked as r
inner join {{ ref('smard_series') }} as s using (filter_id, region, resolution)
where r.version_rank = 1
    and r.value is not null
    and {{ to_berlin('epoch_ms(r.ts_ms)') }} >= cast('{{ var("start_date") }}' as timestamp)
