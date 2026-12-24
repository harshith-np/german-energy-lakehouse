select filter_id, region, resolution, ts_ms, value, source_url, ingested_at
from {{ source('landing', 'smard') }}
