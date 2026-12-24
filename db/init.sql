-- Schema for the market pipeline. Safe to run many times.

-- One row per symbol per minute. Built up from trades as they arrive.
create table if not exists bars_1m (
    symbol           text        not null,
    bucket           timestamptz not null,       -- start of the minute (UTC)
    open             double precision not null,
    high             double precision not null,
    low              double precision not null,
    close            double precision not null,
    volume           double precision not null,  -- coins traded
    notional         double precision not null,  -- dollars traded (sum of price x size)
    vwap             double precision generated always as (notional / nullif(volume, 0)) stored,
    trades           integer     not null,
    buy_volume       double precision not null,  -- volume where the buyer started the trade
    first_event_time timestamptz not null,       -- decides which trade is the open
    last_event_time  timestamptz not null,       -- decides which trade is the close
    updated_at       timestamptz not null default now(),
    primary key (symbol, bucket)
);

create table if not exists alerts (
    symbol     text        not null,
    bucket     timestamptz not null,
    kind       text        not null,             -- price_move | volume_spike
    severity   text        not null,             -- warning | critical
    value      double precision not null,        -- the z-score or volume multiple
    threshold  double precision not null,
    details    jsonb       not null default '{}',
    created_at timestamptz not null default now(),
    primary key (symbol, bucket, kind)
);

-- Exactly-once bookkeeping: a micro-batch is written in the same transaction as
-- this row, so if Spark retries a batch after a crash it is recognised and skipped.
create table if not exists sink_batches (
    query_id       text        not null,
    batch_id       bigint      not null,
    committed_at   timestamptz not null default now(),
    trades         integer     not null,
    bars_touched   integer     not null,
    alerts_raised  integer     not null,
    max_event_time timestamptz,
    ingest_lag_ms  double precision,             -- now minus the newest trade's arrival at the producer
    primary key (query_id, batch_id)
);

create table if not exists dead_letters (
    id          bigserial primary key,
    received_at timestamptz not null default now(),
    batch_id    bigint      not null,
    reason      text        not null,
    raw         text
);

-- Spark's own progress reports: throughput, batch time, rows dropped as too late.
create table if not exists stream_progress (
    query_name          text        not null,
    batch_id            bigint      not null,
    reported_at         timestamptz not null,
    input_rows          bigint,
    input_rows_per_sec  double precision,
    processed_rows_per_sec double precision,
    batch_duration_ms   bigint,
    watermark           timestamptz,
    dropped_late_rows   bigint,
    state_rows          bigint,
    primary key (query_name, batch_id)
);

create index if not exists alerts_time on alerts (bucket desc);
create index if not exists sink_batches_time on sink_batches (committed_at desc);

-- If TimescaleDB is installed (it is in docker compose), store bars as a hypertable:
-- automatic time partitioning and compression. Plain Postgres works too.
do $$
begin
    if exists (select 1 from pg_available_extensions where name = 'timescaledb') then
        create extension if not exists timescaledb;
        perform create_hypertable('bars_1m', 'bucket', if_not_exists => true, migrate_data => true);
    end if;
end $$;
