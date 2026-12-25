-- State of the analytics agent and the role of its API. Run once as the database owner, then grant the role to
-- the login the service uses:
--   psql -v ON_ERROR_STOP=1 -f schema.sql -c 'grant credit_analytics to <login>'
-- LangGraph creates and migrates its checkpoint tables in schema `analytics` when the service starts.
do $$
begin
    if not exists (select from pg_roles where rolname = 'credit_analytics') then
        create role credit_analytics nologin;
    end if;
end
$$;

create schema if not exists ops;
create schema if not exists analytics;

create table if not exists ops.analyses (
    analysis_id uuid primary key,
    request_id uuid not null unique,
    question text not null,
    requested_by text not null,
    status text not null default 'running'
        check (status in ('running', 'waiting', 'published', 'stopped', 'rejected')),
    stage text not null default 'scope',
    gate jsonb,
    view jsonb,
    pending_decision jsonb,
    stop_reason text,
    failures integer not null default 0,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);
create index if not exists analyses_running on ops.analyses (updated_at) where status = 'running';

create table if not exists ops.analysis_decisions (
    decision_id bigint generated always as identity primary key,
    analysis_id uuid not null references ops.analyses,
    gate text not null check (gate in ('clarify', 'plan', 'insight', 'publish')),
    decision text not null check (decision in ('approve', 'edit', 'reject')),
    ref text not null,
    comment text,
    decided_by text not null,
    decided_at timestamptz not null default now()
);

grant usage, create on schema analytics to credit_analytics;
grant usage on schema ops to credit_analytics;
grant select, insert, update on ops.analyses to credit_analytics;
grant select, insert on ops.analysis_decisions to credit_analytics;
