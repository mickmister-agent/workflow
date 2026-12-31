import { runWorkflow } from '@tanstack/workflow-core'
import type { AnyWorkflowDefinition } from '@tanstack/workflow-core'
import { createRunStoreAdapter } from '@tanstack/workflow-runtime'
import type { S3WorkflowStore } from './types.js'

/** One explicit claim, one core drive. No global sweep or ambient owner adoption. */
export async function claimSingleRun(store: S3WorkflowStore, args: {
  runId: string; owner: string; leaseMs: number
}) {
  const result = await store.claimRun({ runId: args.runId, leaseOwner: args.owner,
    leaseMs: args.leaseMs, now: Date.now() })
  if (result.kind !== 'claimed') throw new Error(`Run not claimed: ${result.kind}`)
  const generation = result.run.lease?.generation
  if (generation === undefined) throw new Error('Missing claimed generation')
  const fence = { owner: args.owner, generation }
  let failure: { error: unknown } | undefined
  let driven = false
  function assertHealthy() { if (failure) throw failure.error }
  function sameRun(id: string) {
    assertHealthy()
    if (id !== args.runId) throw new Error('Single-run boundary mismatch')
  }
  async function write<T>(fn: () => Promise<T>): Promise<T> {
    assertHealthy()
    try { return await fn() }
    catch (error) { failure ??= { error }; throw error }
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
    /** Required around ALL protected effects, including after caught step errors.
     * Cannot cancel already-issued external work. Receiver idempotency remains required. */
    async protect<T>(effect: () => Promise<T>): Promise<T> {
      assertHealthy()
      const current = await store.loadRun(args.runId)
      assertHealthy()
      if (current?.lease?.owner !== fence.owner || current.lease.generation !== fence.generation || current.lease.expiresAt <= Date.now())
        throw new Error('Protected work denied: ownership lost')
      return effect()
    },
    heartbeat: () => write(() => store.heartbeatRunLease({ runId: args.runId,
      leaseOwner: args.owner, leaseGeneration: generation, leaseMs: args.leaseMs, now: Date.now() })),
    async release() {
      await store.releaseRunLease({ runId: args.runId, leaseOwner: args.owner, leaseGeneration: generation })
    },
    async drive(workflow: AnyWorkflowDefinition) {
      assertHealthy()
      if (driven) throw new Error('Single-run worker already driven')
      driven = true
      try {
        const run = await store.loadRun(args.runId)
        if (!run || run.workflowId !== workflow.id || run.workflowVersion !== workflow.version)
          throw new Error('Exact workflow identity/version required')
        const pending = await store.loadPendingDelivery(args.runId)
        const state = await store.loadRunState(args.runId)
        for await (const _event of runWorkflow({ workflow, runStore, runId: args.runId, telemetry: false,
          ...(pending ?? (state ? { recover: true } : { input: run.input })) })) { /* persisted by native engine */ }
        // Official core swallows storage exceptions. Never trust completion alone.
        assertHealthy()
        return await store.loadRun(args.runId)
      } finally {
        await store.releaseRunLease({ runId: args.runId, leaseOwner: args.owner, leaseGeneration: generation })
      }
    },
  }
}
