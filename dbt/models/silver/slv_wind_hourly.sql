-- The `historical` archive has passed DWD quality control, so it wins over `recent`.
select
    lpad(stations_id, 5, '0') as station_id,
    strptime(mess_datum, '%Y%m%d%H') as hour_utc,
    {{ dwd_number('f') }} as wind_speed_ms,
    {{ dwd_number('d') }} as wind_direction_deg
from {{ ref('brz_dwd_wind') }}
qualify row_number() over (
    partition by stations_id, mess_datum
    order by contains(source_url, '/historical/') desc, ingested_at desc
) = 1
