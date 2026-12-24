select stations_id, mess_datum, qn_9, tt_tu, rf_tu, source_url, ingested_at
from {{ source('landing', 'dwd_air_temperature') }}
