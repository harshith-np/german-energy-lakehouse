select stations_id, mess_datum, qn_592, fd_lberg, fg_lberg, sd_lberg, source_url, ingested_at
from {{ source('landing', 'dwd_solar') }}
