create temporary table batch_bounds on commit drop as
with b as (
    select id, updated_at from prep.events_typed where batch_id = %(batch)s
), dates as (
    select id, valid_from from seismo.event_history where id in (select id from b)
    union
    select id, updated_at from b
)
select id, valid_from, lead(valid_from) over (partition by id order by valid_from) as valid_to
from dates;

update seismo.event_history h set valid_to = b.valid_to
from batch_bounds b
where h.id = b.id and h.valid_from = b.valid_from and h.valid_to is distinct from b.valid_to;

insert into seismo.event_history (id, ts, mag, place, lon, lat, depth_km, valid_from, valid_to)
select n.id, n.ts, n.mag, n.place, n.lon, n.lat, n.depth_km, b.valid_from, b.valid_to
from prep.events_typed n join batch_bounds b on b.id = n.id and b.valid_from = n.updated_at
where n.batch_id = %(batch)s
on conflict (id, valid_from) do nothing;
