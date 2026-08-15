create table if not exists grain_leases (
    type_name   text not null,
    key         text not null,
    owner       text not null,
    epoch       bigint not null default 0,
    expires_at  double precision not null,
    primary key (type_name, key)
);

create table if not exists grain_state (
    type_name   text not null,
    key         text not null,
    state       jsonb not null,
    updated_at  timestamptz not null default now(),
    primary key (type_name, key)
);
