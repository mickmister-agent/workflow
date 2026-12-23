# @tanstack/workflow-store-drizzle-postgres

Experimental Drizzle/Postgres durable execution store for TanStack Workflow.

See the main [Persistence guide](../../docs/guide/persistence.md) and
[Store adapters API](../../docs/api/store-adapters.md).
Maintainers changing the durable schema should follow
[SCHEMA_MIGRATIONS.md](./SCHEMA_MIGRATIONS.md).

This adapter implements the `WorkflowExecutionStore` contract from
`@tanstack/workflow-runtime`. Drizzle is only the database execution surface; the
workflow runtime remains backed by the store contract.

## Usage

```bash
pnpm add @tanstack/workflow-store-drizzle-postgres drizzle-orm pg
```

```ts
import { drizzle } from 'drizzle-orm/node-postgres'
import { createDrizzlePostgresWorkflowStore } from '@tanstack/workflow-store-drizzle-postgres'

const db = drizzle(pool)
const store = createDrizzlePostgresWorkflowStore({ db })
```

For a fresh database, apply all package-owned migrations in order during
setup/deploy:

```bash
psql -v ON_ERROR_STOP=1 --single-transaction "$DATABASE_URL" -f node_modules/@tanstack/workflow-store-drizzle-postgres/migrations/0000_workflow_store.sql -f node_modules/@tanstack/workflow-store-drizzle-postgres/migrations/0001_fair_timer_claims.sql -f node_modules/@tanstack/workflow-store-drizzle-postgres/migrations/0002_delivery_recovery.sql
```

For an existing database, apply only missing migrations in that same sequence
using the `workflow_schema_migrations` ledger. Before starting the matching
runtime/store pair, drain and stop old workers; do not mix old workers with the
new store. Migration `0002` retains legacy identity-only receipts as duplicate
tombstones, but cannot reconstruct their lost payloads. Reconcile those receipts
explicitly before rollout. See [DELIVERY_RECOVERY.md](./DELIVERY_RECOVERY.md) for
paired-runtime rollout requirements and legacy receipt/recovery limits.

`store.ensureSchema()` remains available for tests, local demos, and explicit
admin bootstrap scripts. Production deploys should prefer the published SQL
migration artifact so schema changes are reviewed and repeatable.

The migrations create `workflow_schema_migrations` and record each applied
Workflow store migration ID. Future schema changes will ship as additional
numbered SQL files in this package.
