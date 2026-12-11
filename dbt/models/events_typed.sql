select
    batch_id,
    line_no,
    nullif(btrim(id), '') as id,
    to_timestamp(ts_ms::bigint / 1000.0) as ts,
    to_timestamp(updated_ms::bigint / 1000.0) as updated_at,
    mag::double precision as mag,
    place,
    lon::double precision as lon,
    lat::double precision as lat,
    depth_km::double precision as depth_km
from {{ ref('event_fields') }}
