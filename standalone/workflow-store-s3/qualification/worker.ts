import assert from 'node:assert/strict'
import { once } from 'node:events'
import { metrics } from '@opentelemetry/api'
import { createWorkflow } from '@tanstack/workflow-core'
import { createS3WorkflowStore, claimSingleRun, S3StoreConflictError } from '@candidate/workflow-store-s3'
import { boundedClient, recorder } from './metrics.js'
import { LIMITS } from './protocol.js'
import type { Command, Message } from './protocol.js'

const send = (message: Message) => new Promise<void>((resolve, reject) => process.send!(message, (e: Error | null) => e ? reject(e) : resolve()))
process.once('message', async ({ config, action, runId, mode, value }: Command) => {
  const record = recorder(); metrics.setGlobalMeterProvider(record.provider)
  const transport = boundedClient({ endpoint: config.endpoint, region: 'auto', forcePathStyle: true, credentials: config.credentials }, record, LIMITS.childAttempts, LIMITS.timeoutMs)
  const store = createS3WorkflowStore({ bucket: config.bucket, prefix: config.prefix, conditionalWrites: true, maxScanObjects: LIMITS.scanObjects,
    client: { endpoint: config.endpoint, region: 'auto', forcePathStyle: true, followRegionRedirects: false, credentials: config.credentials, requestHandler: transport.config.requestHandler } })
  const done = async (value?: unknown) => send({ kind: 'done', value, metrics: record.snapshot() })
  try {
    const workflowId = mode ?? 'answer'
    if (action === 'create') {
      await store.createRun({ runId, workflowId, workflowVersion: 'v1', input: { original: runId }, now: Date.now() }); await done()
    } else if (action === 'inspect') {
      await done({ run: await store.loadRun(runId), events: await store.readEvents({ runId }), pending: await store.loadPendingDelivery(runId) })
    } else if (action === 'answer' || action === 'approval') {
      // Exact fixed envelopes are deliberately not accepted through argv or environment.
      const run = await store.loadRun(runId)
      if (action === 'answer') {
        const delivery = { signalId: `${runId}-reply`, name: 'answer', stepId: run?.waitingFor?.stepId, payload: { exact: [runId, 17, false, null] }, meta: { origin: 'qualification' } }
        const first = await store.deliverSignal({ runId, delivery, now: Date.now() })
        if (first.kind === 'delivered') {
          assert.equal((await store.deliverSignal({ runId, delivery, now: Date.now() })).kind, 'duplicate')
          await assert.rejects(store.deliverSignal({ runId, delivery: { ...delivery, payload: { exact: ['changed'] } }, now: Date.now() }))
        }
        await done(first.kind)
      } else {
        assert.ok(run?.pendingApproval)
        const approval = { approvalId: run.pendingApproval.approvalId, approved: true, feedback: 'exact feedback', meta: { reviewer: 'qualification' } }
        assert.equal((await store.deliverApproval({ runId, approval, now: Date.now() })).kind, 'delivered')
        assert.equal((await store.deliverApproval({ runId, approval, now: Date.now() })).kind, 'duplicate')
        await done(approval)
      }
    } else if (action === 'due') {
      const due = await store.claimDueTimers({ now: Date.now(), limit: 1, leaseOwner: 'timer-admin', leaseMs: 60000 })
      assert.equal(due.length, 1)
      const run = await store.loadRun(runId); assert.ok(run?.waitingFor)
      assert.equal((await store.deliverSignal({ runId, now: Date.now(), delivery: { name: '__timer', stepId: run.waitingFor.stepId, signalId: due[0].signalId, payload: undefined } })).kind, 'delivered')
      await done()
    } else if (action === 'discover') {
      await done(await store.listRuns({ limit: 16 }))
    } else if (action === 'claim' || action === 'stale') {
      let worker: Awaited<ReturnType<typeof claimSingleRun>>
      try {
        worker = await claimSingleRun(store, { runId, owner: `process-${process.pid}`, leaseMs: action === 'stale' ? 5000 : 30000 })
      } catch (error) {
        // Only exact ownership/conditional rejection from the claim itself counts.
        // SDK/transport/assertion errors must retain the generic failure path.
        if (action === 'claim' && (error instanceof S3StoreConflictError ||
          (error instanceof Error && error.message === 'Run not claimed: not-claimable'))) {
          await send({ kind: 'claim-denied', metrics: record.snapshot() })
          return
        }
        throw error
      }
      const run = await store.loadRun(runId); assert.ok(run?.lease?.generation)
      if (action === 'claim') {
        await send({ kind: 'ready', value: run.lease, metrics: record.snapshot() })
        await new Promise<void>(r => process.once('message', () => r())); await worker.release(); await done(run.lease)
      }
      else {
        const lease = run.lease; const fence = { owner: lease.owner, generation: lease.generation! }
        await send({ kind: 'ready', value: lease, metrics: record.snapshot() })
        await new Promise<void>(r => process.once('message', () => r()))
        const before = await store.loadRun(runId)
        await assert.rejects(store.appendEvents({ runId, expectedNextIndex: 0, events: [], fence }), /Stale/)
        await assert.rejects(store.saveRunState({ state: { runId, workflowId: 'answer', input: {}, status: 'running', createdAt: 1, updatedAt: 1 }, fence }), /Stale/)
        await assert.rejects(store.scheduleTimer({ runId, workflowId: 'answer', signalId: 'stale', wakeAt: 1, now: Date.now(), fence }), /Stale/)
        await assert.rejects(worker.heartbeat(), /Stale/)
        await assert.rejects(worker.protect(async () => { throw new Error('Must not execute') }), /ownership lost|Stale/)
        await worker.release(); assert.deepEqual(await store.loadRun(runId), before)
        await done({ denied: 5 })
      }
    } else if (action === 'long') {
      const worker = await claimSingleRun(store, { runId, owner: `process-${process.pid}`, leaseMs: 15000, autoRenew: { intervalMs: 3000 } })
      const initial = await store.loadRun(runId); assert.ok(initial?.lease)
      const workflow = createWorkflow({ id: workflowId, version: 'v1' }).handler(ctx =>
        ctx.step('long-turn', () => worker.protect(async signal => {
          // Register before ready: the parent releases this callback only after
          // original expiry, persisted renewal and independent claim denial.
          const resumed = once(process, 'message', { signal })
          await send({ kind: 'ready', value: initial.lease, metrics: record.snapshot() })
          await resumed
          worker.assertHealthy()
          return { renewed: true }
        })))
      assert.equal((await worker.drive(workflow))?.status, 'finished')
      const completed = await store.loadRun(runId)
      assert.equal(completed?.lease, undefined)
      await done({ status: completed?.status, released: true })
    } else if (action === 'drive' || action === 'crash') {
      const worker = await claimSingleRun(store, { runId, owner: `process-${process.pid}`, leaseMs: action === 'crash' ? 8000 : 60000 })
      const workflow = createWorkflow({ id: workflowId, version: 'v1' }).handler(async ctx => {
        if (workflowId === 'approval') return ctx.approve({ title: 'Approve?', id: 'approve' })
        if (workflowId === 'timer') { await ctx.sleepUntil(Date.now() + 100, { id: 'nap' }); return { awake: true } }
        const original = await ctx.step('original', () => ({ preserved: true, runId: ctx.runId }))
        if (workflowId === 'crash') return ctx.step('interrupted', async () => {
          if (action === 'crash') { await send({ kind: 'ready', metrics: record.snapshot() }); await new Promise<void>(r => process.once('message', () => r())) }
          return 'recovered'
        })
        const answer = await ctx.waitForEvent('answer', { id: 'answer' })
        return { original, answer }
      })
      const result = await worker.drive(workflow); await done(result?.status)
    } else if (action === 'fail') { assert.equal(value, 'deliberate-local-failure'); throw new Error('Deliberate local failure') }
    else throw new Error('Unknown action')
  } catch { await send({ kind: 'failed', metrics: record.snapshot() }); process.exitCode = 1 }
  finally { store.close(); transport.destroy(); process.disconnect() }
})
