create schema if not exists stg;
create schema if not exists seismo;

create table if not exists stg.batches (
    batch_id text primary key,
    sha256 text not null,
    loaded_at timestamptz not null default now()
);

create table if not exists stg.features (
    batch_id text references stg.batches,
    line_no integer,
    feature jsonb not null,
    primary key (batch_id, line_no)
);

create table if not exists seismo.applied_batches (
    batch_id text primary key references stg.batches,
    applied_at timestamptz not null default now()
);

create table if not exists seismo.event_history (
    id text,
    ts timestamptz not null,
    mag double precision not null,
    place text,
    lon double precision not null,
    lat double precision not null,
    depth_km double precision not null,
    valid_from timestamptz,
    valid_to timestamptz,
    is_current boolean generated always as (valid_to is null) stored,
    primary key (id, valid_from),
    check (valid_to > valid_from)
);

create unique index if not exists event_history_current on seismo.event_history (id) where is_current;

create or replace view seismo.events as
select id, ts, mag, place, lon, lat, depth_km, valid_from as updated_at
from seismo.event_history where is_current;
