import assert from 'node:assert/strict'
import { S3Client } from '@aws-sdk/client-s3'
import { createWorkflow } from '@tanstack/workflow-core'
import { defineWorkflowRuntime } from '@tanstack/workflow-runtime'
import { createS3WorkflowStore } from './adapter.ts'
import { claimScoped } from './boundary.ts'
import { httpReceiver, protectedAction } from './protected-action.ts'

const [endpoint, receiverEndpoint, mode] = process.argv.slice(2)
const clientOptions = { endpoint, region: 'auto', forcePathStyle: true,
  credentials: { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' } }
const base = createS3WorkflowStore({ bucket: 'bucket', prefix: 'compat/', conditionalWrites: true,
  writeIntervalMs: 1000, client: clientOptions })
const scoped = claimScoped(base, { poisonOnStorageFailure: true })
const action = protectedAction(new S3Client({ ...clientOptions, maxAttempts: 1 }),
  httpReceiver(receiverEndpoint), () => scoped.assertHealthy())
let blockedSubsequent = false
const workflow = createWorkflow({ id: 'external', version: 'v1' }).handler(async ctx => {
  try {
    return await ctx.step('external-effect', step => action('external', step))
  } catch (error) {
    // Deliberately swallow the engine/storage exception, then try another
    // protected action directly (not merely another failing engine append).
    let unhealthy = false
    try { scoped.assertHealthy() } catch { unhealthy = true }
    if (unhealthy) {
      try { await action('external', { id: 'subsequent' }) }
      catch { blockedSubsequent = true }
    }
    throw error
  }
})
const runtime = defineWorkflowRuntime({ store: scoped, telemetry: false,
  workflows: { external: { load: async () => workflow } } })
let result
if (mode === 'first') {
  result = await runtime.startRun({ workflowId: 'external', runId: 'external', input: {}, leaseMs: 60_000 })
} else {
  if (mode === 'audit') {
    await assert.rejects(action('external', { id: 'external:external-effect' }), /Unresolved durable intent/)
  } else {
  // Exported core drive, just as in the earlier inbox recovery probe.
  const { runWorkflow } = await import('@tanstack/workflow-core')
  const { createRunStoreAdapter } = await import('@tanstack/workflow-runtime')
  const claim = await scoped.claimRun({ runId: 'external', leaseOwner: 'fresh-worker', now: Date.now(), leaseMs: 60_000 })
  assert.equal(claim.kind, 'claimed')
  for await (const _ of runWorkflow({ workflow, runId: 'external', recover: true, telemetry: false,
    runStore: createRunStoreAdapter(scoped) })) { /* consume public events */ }
  await scoped.releaseRunLease({ runId: 'external', leaseOwner: 'fresh-worker' })
  }
}
const run = await base.loadRun('external')
const events = await base.readEvents({ runId: 'external' })
const report = { result: result?.kind, status: run?.status, blockedSubsequent,
  finished: events.filter(e => e.eventType === 'STEP_FINISHED').length }
if (process.send) await new Promise<void>((resolve, reject) => process.send!(report, error => error ? reject(error) : resolve()))
// No orderly worker teardown or in-memory handoff.
process.kill(process.pid, 'SIGKILL')
