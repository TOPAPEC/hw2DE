select batch_id, count(*) as raw_rows from stg.features group by batch_id order by batch_id;

select batch_id from seismo.applied_batches order by batch_id;

select count(*) as ods_rows, count(distinct id) as ods_ids from seismo.events;

select count(*) as scd_rows, count(distinct (id, valid_from)) as scd_keys,
    count(*) filter (where is_current) as scd_current
from seismo.event_history;

select count(*) as invalid_intervals from (
    select valid_to, lead(valid_from) over (partition by id order by valid_from) as next_start
    from seismo.event_history
) b where valid_to is distinct from next_start;

select id, mag, valid_from, valid_to, is_current
from seismo.event_history order by id, valid_from;
