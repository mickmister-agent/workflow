import { runWorkflow } from '@tanstack/workflow-core'
import type { AnyWorkflowDefinition } from '@tanstack/workflow-core'
import { createRunStoreAdapter } from '@tanstack/workflow-runtime'
import type { S3WorkflowStore } from './types.js'

/** One explicit claim, one core drive. No global sweep or ambient owner adoption. */
export async function claimSingleRun(store: S3WorkflowStore, args: {
  runId: string; owner: string; leaseMs: number
  /** Opt in during drive() only. Allow ample room for paced writes and network latency. */
  autoRenew?: { intervalMs: number }
}) {
  const interval = args.autoRenew?.intervalMs
  if (interval !== undefined && (!Number.isFinite(interval) || interval < 1 ||
    interval >= args.leaseMs || interval > 2_147_483_647))
    throw new Error('Renewal interval must be positive and shorter than the lease')
  const result = await store.claimRun({ runId: args.runId, leaseOwner: args.owner,
    leaseMs: args.leaseMs, now: Date.now() })
  if (result.kind !== 'claimed') throw new Error(`Run not claimed: ${result.kind}`)
  const generation = result.run.lease?.generation
  if (generation === undefined) throw new Error('Missing claimed generation')
  const fence = { owner: args.owner, generation }
  const controller = new AbortController()
  let failure: { error: unknown } | undefined
  let driven = false
  let closed = false
  let renewing = false
  let renewalTimer: ReturnType<typeof setTimeout> | undefined
  let expiryTimer: ReturnType<typeof setTimeout> | undefined
  let expiresAt = result.run.lease!.expiresAt
  let tail: Promise<unknown> = Promise.resolve()
  let releasing: Promise<void> | undefined
  function stop() {
    renewing = false
    clearTimeout(renewalTimer)
    clearTimeout(expiryTimer)
  }
  function fail(error: unknown) {
    failure ??= { error }
    stop()
    controller.abort(failure.error)
  }
  function assertHealthy() {
    if (failure) throw failure.error
    if (closed) throw new Error('Single-run worker closed')
    if (interval !== undefined && Date.now() >= expiresAt) {
      fail(new Error('Protected work denied: lease expired'))
      throw failure!.error
    }
  }
  function sameRun(id: string) {
    assertHealthy()
    if (id !== args.runId) throw new Error('Single-run boundary mismatch')
  }
  // Serialize the complete read/pace/conditional-write operation, not just PUT.
  // Otherwise our own heartbeat can invalidate a checkpoint's snapshot (or vice versa).
  function write<T>(fn: () => Promise<T>): Promise<T> {
    const operation = tail.then(async () => {
      assertHealthy()
      try { return await fn() }
      catch (error) { fail(error); throw error }
    })
    tail = operation.catch(() => {})
    return operation
  }
  function watchExpiry() {
    clearTimeout(expiryTimer)
    if (!renewing) return
    expiryTimer = setTimeout(() => {
      if (Date.now() >= expiresAt) fail(new Error('Protected work denied: lease expired'))
      else watchExpiry()
    }, Math.min(2_147_483_647, Math.max(1, expiresAt - Date.now())))
    expiryTimer.unref()
  }
  function heartbeat() {
    return write(async () => {
      const now = Date.now()
      await store.heartbeatRunLease({ runId: args.runId,
        leaseOwner: args.owner, leaseGeneration: generation, leaseMs: args.leaseMs, now })
      // Conservative bound; never infer extra lifetime from response arrival time.
      expiresAt = Math.max(expiresAt, now + args.leaseMs)
      if (failure) throw failure.error
      if (!closed) assertHealthy()
      watchExpiry()
    })
  }
  function scheduleRenewal() {
    if (!renewing || interval === undefined) return
    renewalTimer = setTimeout(() => {
      void heartbeat().then(scheduleRenewal, error => { if (!closed) fail(error) })
    }, interval)
    renewalTimer.unref()
  }
  function release() {
    if (releasing) return releasing
    closed = true
    stop()
    // Cache before abort: synchronous listeners may reenter release().
    // No new work admitted; drain already-issued writes/renewals before cleanup.
    releasing = tail.then(async () => {
      await store.releaseRunLease({ runId: args.runId, leaseOwner: args.owner, leaseGeneration: generation })
    })
    controller.abort(new Error('Single-run worker closed'))
    return releasing
  }
  const runStore = createRunStoreAdapter({
    loadRunState: (id) => { sameRun(id); return store.loadRunState(id) },
    readEvents: (a) => { sameRun(a.runId); return store.readEvents(a) },
    saveRunState: (a) => { sameRun(a.state.runId); return write(() => store.saveRunState({ ...a, fence })) },
    appendEvents: (a) => { sameRun(a.runId); return write(() => store.appendEvents({ ...a, fence })) },
    deleteRun: () => Promise.reject(new Error('Deletion inside a drive unsupported')),
  })
  return {
    assertHealthy,
    /** Cooperative only: pass to model/tool clients. Aborted on failure or worker exit. */
    signal: controller.signal,
    /** Required around ALL protected effects, including after caught step errors.
     * Cannot undo already-issued external work. Receiver idempotency remains required. */
    async protect<T>(effect: (signal: AbortSignal) => Promise<T>): Promise<T> {
      assertHealthy()
      try {
        const current = await store.loadRun(args.runId)
        assertHealthy()
        if (current?.lease?.owner !== fence.owner || current.lease.generation !== fence.generation || current.lease.expiresAt <= Date.now())
          throw new Error('Protected work denied: ownership lost')
      } catch (error) { fail(error); throw error }
      return effect(controller.signal)
    },
    heartbeat,
    release,
    async drive(workflow: AnyWorkflowDefinition) {
      if (driven) throw new Error('Single-run worker already driven')
      driven = true
      let completed: Awaited<ReturnType<S3WorkflowStore['loadRun']>>
      try {
        assertHealthy()
        if (interval !== undefined) {
          renewing = true
          watchExpiry()
          scheduleRenewal()
        }
        const run = await store.loadRun(args.runId)
        if (!run || run.workflowId !== workflow.id || run.workflowVersion !== workflow.version)
          throw new Error('Exact workflow identity/version required')
        const pending = await store.loadPendingDelivery(args.runId)
        const state = await store.loadRunState(args.runId)
        for await (const _event of runWorkflow({ workflow, runStore, runId: args.runId, telemetry: false,
          ...(pending ?? (state ? { recover: true } : { input: run.input })) })) { /* persisted by native engine */ }
        // Official core swallows storage exceptions. Never trust completion alone.
        assertHealthy()
        completed = await store.loadRun(args.runId)
      } finally {
        await release()
      }
      // A renewal may fail while the final read is in flight. release() drains it.
      if (failure) throw failure.error
      return completed
    },
  }
}
