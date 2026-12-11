select n.id, n.updated_at
from prep.events_typed n join seismo.event_history h on n.id = h.id and n.updated_at = h.valid_from
where n.batch_id = %(batch)s and
    (n.ts, n.mag, n.place, n.lon, n.lat, n.depth_km) is distinct from
    (h.ts, h.mag, h.place, h.lon, h.lat, h.depth_km)
limit 1;
