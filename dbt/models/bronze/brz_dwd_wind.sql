select stations_id, mess_datum, qn_3, f, d, source_url, ingested_at
from {{ source('landing', 'dwd_wind') }}
