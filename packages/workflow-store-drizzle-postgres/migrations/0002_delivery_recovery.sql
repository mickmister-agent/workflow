alter table "workflow_runs" add column if not exists lease_generation bigint not null default 0;

alter table "workflow_signal_deliveries" add column if not exists envelope jsonb;

alter table "workflow_signal_deliveries" add column if not exists target jsonb;

alter table "workflow_signal_deliveries" add column if not exists consumed_at bigint;

insert into "workflow_schema_migrations" (migration_id, package_name, package_version, applied_at) values ('0002_delivery_recovery', '@tanstack/workflow-store-drizzle-postgres', null, cast(extract(epoch from now()) * 1000 as bigint)) on conflict (migration_id) do nothing;
