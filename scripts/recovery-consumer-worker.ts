// Copied into the fresh consumer directory before execution. All bare imports
// resolve there, never in the source checkout or orchestration script directory.
import assert from 'node:assert/strict'
import { readFileSync, realpathSync, writeFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { createRequire } from 'node:module'
import pg from 'pg'
import { drizzle } from 'drizzle-orm/node-postgres'
import { createWorkflow } from '@tanstack/workflow-core'
import { defineWorkflowRuntime } from '@tanstack/workflow-runtime'
import { createDrizzlePostgresWorkflowStore } from '@tanstack/workflow-store-drizzle-postgres'

const [mode, kind, boundary] = process.argv.slice(2)
const consumer = realpathSync(process.cwd())
const versions = { 'workflow-core': '0.0.5', 'workflow-runtime': '0.0.4-recovery.2', 'workflow-store-drizzle-postgres': '0.0.6-recovery.2' }
for (const [name, version] of Object.entries(versions)) {
  const entry = realpathSync(fileURLToPath(import.meta.resolve(`@tanstack/${name}`)))
  assert(entry.startsWith(consumer + '/node_modules/'))
  assert(entry.endsWith('/dist/index.js'))
  const pkgPath = fileURLToPath(import.meta.resolve(`@tanstack/${name}/package.json`))
  const pkg = JSON.parse(readFileSync(pkgPath, 'utf8'))
  assert.equal(pkg.version, version)
  const localRequire = createRequire(pkgPath)
  for (const [dependency, expected] of Object.entries(versions)) {
    const logical = `@tanstack/${dependency}`
    if (!pkg.dependencies?.[logical]) continue
    assert.equal(pkg.dependencies[logical], expected)
    const nested = realpathSync(localRequire.resolve(`${logical}/package.json`))
    assert(nested.startsWith(consumer + '/node_modules/'))
    assert.equal(nested, realpathSync(fileURLToPath(import.meta.resolve(`${logical}/package.json`))))
    assert.equal(JSON.parse(readFileSync(nested, 'utf8')).version, expected)
  }
}
const client = new pg.Pool({ connectionString: process.env.RECOVERY_DATABASE_URL, max: 2 })
const store = createDrizzlePostgresWorkflowStore({ db: drizzle(client) })
const runId = `${kind}-${boundary}`
const signal = { signalId: `receipt-${runId}`, name: 'answer', stepId: 'wait', payload: { answer: 42, nested: { notes: ['retained', 'complete'] } }, meta: { source: 'release-consumer', correlation: runId } }
let approval: any
const workflow = createWorkflow({ id: 'recovery', version: 'v1' }).handler(async (ctx: any) => {
  const answer = kind === 'signal' ? await ctx.waitForEvent('answer', { id: 'wait' }) : await ctx.approve({ id: 'review', title: 'Review' })
  await ctx.step('effect', async () => {
    // No uniqueness constraint hides a duplicated effect. The native checkpoint
    // is responsible for skipping this callback on subsequent recovery.
    await client.query('insert into release_consumer_effects(run_id) values ($1)', [runId])
    return 'checkpointed'
  })
  return answer
})
const runtime = () => defineWorkflowRuntime({ store, workflows: { recovery: { load: async () => workflow } }, defaultLeaseMs: 1000 })
const die = () => process.kill(process.pid, 'SIGKILL')
try {
  if (mode === 'migrate') {
    const root = dirname(fileURLToPath(import.meta.resolve('@tanstack/workflow-store-drizzle-postgres/package.json')))
    for (const file of ['0000_workflow_store.sql', '0001_fair_timer_claims.sql', '0002_delivery_recovery.sql']) {
      await client.query(readFileSync(resolve(root, 'migrations', file), 'utf8'))
    }
    await client.query('create table release_consumer_effects (run_id text not null)')
    const version = await client.query('show server_version')
    console.log(`Native PostgreSQL server version: ${version.rows[0].server_version}`)
  } else if (mode === 'setup') {
    assert.equal((await runtime().startRun({ workflowId: 'recovery', runId, input: {} })).kind, 'paused')
  } else {
    const run = await store.loadRun(runId)
    approval = { approvalId: run.pendingApproval?.approvalId ?? '', approved: true, feedback: 'complete feedback retained', meta: { source: 'release-consumer', correlation: runId, notes: ['full', 'metadata'] } }
    // On readback the original approval ID is recoverable from resolution history.
    if (!approval.approvalId) {
      const previous = (await store.readEvents({ runId })).find((e: any) => e.eventType === 'APPROVAL_RESOLVED')
      if (previous) approval.approvalId = previous.event.approvalId
    }
    const admit = () => kind === 'signal' ? runtime().deliverSignal({ runId, ...signal }) : runtime().deliverApproval({ runId, approval })
    if (mode === 'crash') {
      if (boundary === 'admitted') {
        const key = kind === 'signal' ? 'deliverSignal' : 'deliverApproval'
        const original = store[key].bind(store)
        store[key] = async (args: any) => {
          const result = await original(args)
          assert.equal(result.kind, 'delivered')
          assert(await store.loadPendingDelivery(runId))
          die() // Native durable admission committed; driver has not received ACK.
          throw new Error('SIGKILL did not terminate')
        }
      } else {
        const append = store.appendEvents.bind(store)
        store.appendEvents = async (args: any) => {
          const result = await append(args)
          const events = await store.readEvents({ runId })
          const hit = boundary === 'resolved'
            ? events.some((e: any) => e.eventType === (kind === 'signal' ? 'SIGNAL_RESOLVED' : 'APPROVAL_RESOLVED'))
            : events.some((e: any) => e.eventType === 'STEP_FINISHED' && e.stepId === 'effect')
          if (hit) die() // Commit completed; append ACK not returned to core.
          return result
        }
      }
      await admit()
      throw new Error('Expected boundary was not reached')
    } else if (mode === 'recover') {
      await runtime().sweep({ maxScheduledRuns: 0, maxTimers: 0 })
      assert.equal((await store.loadRun(runId)).status, 'finished')
    } else if (mode === 'read') {
      assert.equal(run.status, 'finished')
      assert.deepEqual(run.output, kind === 'signal' ? signal.payload : approval)
      const events = await store.readEvents({ runId })
      const resolutions = events.filter((e: any) => e.eventType === (kind === 'signal' ? 'SIGNAL_RESOLVED' : 'APPROVAL_RESOLVED'))
      assert.equal(resolutions.length, 1)
      const event = resolutions[0].event
      for (const [key, value] of Object.entries(kind === 'signal' ? signal : approval)) assert.deepEqual(event[key], value)
      assert.equal(await store.loadPendingDelivery(runId), undefined)
      assert.equal((await admit()).kind, 'duplicate')
      await runtime().sweep({ maxScheduledRuns: 0, maxTimers: 0 })
      const count = await client.query('select count(*)::int as n from release_consumer_effects where run_id=$1', [runId])
      assert.equal(count.rows[0].n, 1)
      assert.equal(events.filter((e: any) => e.eventType === 'STEP_FINISHED' && e.stepId === 'effect').length, 1)
    } else throw new Error('Unknown consumer mode')
  }
} finally {
  // Actual native readback, including failed assertions. No payload on stdout.
  if (mode !== 'migrate') {
    try {
      const observedRun = await store.loadRun(runId)
      const events = await store.readEvents({ runId })
      const pending = await store.loadPendingDelivery(runId)
      const effects = await client.query('select count(*)::int as n from release_consumer_effects where run_id=$1', [runId])
      writeFileSync(resolve(process.env.RUNNER_TEMP!, 'recovery-private', `${mode}-${runId}-observations.json`), JSON.stringify({
        source: process.env.GITHUB_SHA, githubRunId: process.env.GITHUB_RUN_ID,
        attempt: process.env.GITHUB_RUN_ATTEMPT, job: process.env.GITHUB_JOB,
        case: { runId, kind, boundary, mode }, run: observedRun, events,
        pendingDelivery: pending ?? null, pendingDeliveryCount: pending ? 1 : 0,
        effectCount: effects.rows[0].n,
        resolutionCount: events.filter((e: any) => e.eventType === (kind === 'signal' ? 'SIGNAL_RESOLVED' : 'APPROVAL_RESOLVED')).length,
      }, null, 2), { mode: 0o600 })
    } catch {
      writeFileSync(resolve(process.env.RUNNER_TEMP!, 'recovery-private', `${mode}-${runId}-observation-error.json`), JSON.stringify({ runId, mode, observation: 'readback-failed' }), { mode: 0o600 })
    }
  }
  await client.end()
}
