select count(*) as rows,
    count(*) - count(distinct (id, updated_at)) as duplicates,
    count(*) filter (where id is null or updated_at is null or ts is null or mag is null
        or lon is null or lat is null or depth_km is null) as missing,
    count(*) filter (where mag not between -2 and 10 or lat not between -90 and 90
        or lon not between -180 and 180 or depth_km not between -20 and 800
        or updated_at < ts) as invalid
from prep.events_typed
where batch_id = %(batch)s;
