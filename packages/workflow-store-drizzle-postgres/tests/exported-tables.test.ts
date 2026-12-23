import { readFile } from 'node:fs/promises'
import { PGlite } from '@electric-sql/pglite'
import { eq } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/pglite'
import { expect, test } from 'vitest'
import { workflowRuns, workflowSignalDeliveries } from '../src'

test('exported recovery columns interoperate with the migrated SQL schema', async () => {
  const client = new PGlite()
  try {
    for (const migration of [
      '0000_workflow_store.sql',
      '0001_fair_timer_claims.sql',
    ]) {
      await client.exec(
        await readFile(
          new URL('../migrations/' + migration, import.meta.url),
          'utf8',
        ),
      )
    }
    const db = drizzle(client)
    // Seed the old schema without using metadata for columns not yet migrated.
    await client.query(
      'insert into workflow_runs (run_id, workflow_id, status, input, created_at, updated_at) values ($1, $2, $3, $4, $5, $6)',
      ['run', 'workflow', 'waiting', {}, 1, 1],
    )
    await client.query(
      'insert into workflow_signal_deliveries (run_id, signal_id, created_at) values ($1, $2, $3)',
      ['run', 'legacy', 1],
    )
    await client.exec(
      await readFile(
        new URL('../migrations/0002_delivery_recovery.sql', import.meta.url),
        'utf8',
      ),
    )

    expect(
      await db
        .select({ generation: workflowRuns.leaseGeneration })
        .from(workflowRuns),
    ).toEqual([{ generation: 0 }])
    expect(
      await db
        .select({
          envelope: workflowSignalDeliveries.envelope,
          target: workflowSignalDeliveries.target,
          consumedAt: workflowSignalDeliveries.consumedAt,
        })
        .from(workflowSignalDeliveries),
    ).toEqual([{ envelope: null, target: null, consumedAt: null }])

    const envelope = {
      kind: 'signal',
      signalId: 'retained',
      payload: { answer: 42 },
    }
    const target = { eventIndex: 3, stepId: 'wait', workflowVersion: 'v1' }
    const consumedAt = 1_700_000_000_123
    await db.insert(workflowSignalDeliveries).values({
      runId: 'run',
      signalId: 'retained',
      envelope,
      target,
      consumedAt,
      createdAt: 2,
    })
    await db
      .update(workflowRuns)
      .set({ leaseGeneration: 7 })
      .where(eq(workflowRuns.runId, 'run'))

    expect(
      await db
        .select({
          generation: workflowRuns.leaseGeneration,
          envelope: workflowSignalDeliveries.envelope,
          target: workflowSignalDeliveries.target,
          consumedAt: workflowSignalDeliveries.consumedAt,
        })
        .from(workflowRuns)
        .innerJoin(
          workflowSignalDeliveries,
          eq(workflowRuns.runId, workflowSignalDeliveries.runId),
        )
        .where(eq(workflowSignalDeliveries.signalId, 'retained')),
    ).toEqual([{ generation: 7, envelope, target, consumedAt }])
  } finally {
    await client.close()
  }
})
