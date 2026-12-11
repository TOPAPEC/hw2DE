select
    batch_id,
    line_no,
    feature ->> 'id' as id,
    feature #>> '{properties,time}' as ts_ms,
    feature #>> '{properties,updated}' as updated_ms,
    feature #>> '{properties,mag}' as mag,
    feature #>> '{properties,place}' as place,
    feature #>> '{geometry,coordinates,0}' as lon,
    feature #>> '{geometry,coordinates,1}' as lat,
    feature #>> '{geometry,coordinates,2}' as depth_km
from {{ source('stg', 'features') }}
