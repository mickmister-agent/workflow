import { PGlite } from '@electric-sql/pglite'
import { drizzle } from 'drizzle-orm/pglite'
import { createWorkflow } from '@tanstack/workflow-core'
import { defineWorkflowRuntime } from '@tanstack/workflow-runtime'
import { expect, test } from 'vitest'
import { createDrizzlePostgresWorkflowStore } from '../src'

test.each([
  ['signal', 'admitted'],
  ['approval', 'admitted'],
  ['signal', 'resolved'],
  ['approval', 'resolved'],
] as const)(
  'recovers retained %s after %s without caller resubmission',
  async (kind, boundary) => {
    const client = new PGlite()
    try {
      const db = drizzle(client)
      const store = createDrizzlePostgresWorkflowStore({ db })
      await store.ensureSchema()
      const workflow = createWorkflow({
        id: 'recovery',
        version: 'v1',
      }).handler(async (ctx) => {
        if (kind === 'signal')
          return ctx.waitForEvent('answer', { id: 'exact-wait' })
        return ctx.approve({ id: 'exact-review', title: 'Review' })
      })
      const runtime = () =>
        defineWorkflowRuntime({
          store: createDrizzlePostgresWorkflowStore({ db }),
          workflows: { recovery: { load: async () => workflow } },
        })
      expect(
        (
          await runtime().startRun({
            workflowId: 'recovery',
            runId: 'run',
            input: {},
          })
        ).kind,
      ).toBe('paused')
      const run = (await store.loadRun('run'))!
      const delivery = {
        signalId: 'receipt',
        name: 'answer',
        stepId: 'exact-wait',
        payload: { answer: 42 },
        meta: { source: 'child' },
      }
      const approval = {
        approvalId: run.pendingApproval?.approvalId ?? 'unused',
        approved: true,
        feedback: 'accepted',
        meta: { source: 'human' },
      }
      const admit = () =>
        kind === 'signal'
          ? store.deliverSignal({ runId: 'run', delivery, now: Date.now() })
          : store.deliverApproval({ runId: 'run', approval, now: Date.now() })
      expect(
        (
          await store.deliverSignal({
            runId: 'run',
            delivery: { ...delivery, stepId: 'wrong' },
            now: Date.now(),
          })
        ).kind,
      ).toBe('not-waiting')
      expect(
        (
          await store.deliverApproval({
            runId: 'run',
            approval: { ...approval, approvalId: 'wrong' },
            now: Date.now(),
          })
        ).kind,
      ).toBe('not-waiting')
      expect((await admit()).kind).toBe('delivered')
      expect((await admit()).kind).toBe('duplicate')
      const pendingRetry =
        kind === 'signal'
          ? await runtime().deliverSignal({ runId: 'run', ...delivery })
          : await runtime().deliverApproval({ runId: 'run', approval })
      expect(pendingRetry.kind).toBe('duplicate')
      const conflict = () =>
        kind === 'signal'
          ? store.deliverSignal({
              runId: 'run',
              delivery: { ...delivery, payload: { answer: 43 } },
              now: Date.now(),
            })
          : store.deliverApproval({
              runId: 'run',
              approval: { ...approval, approved: false },
              now: Date.now(),
            })
      await expect(conflict()).rejects.toThrow('Conflicting delivery ID reuse')
      if (boundary === 'resolved') {
        // Core commits the resolution; emulate termination before its next state write.
        const crashing = createDrizzlePostgresWorkflowStore({ db })
        const save = crashing.saveRunState
        crashing.saveRunState = async (args) => {
          if (
            (await store.readEvents({ runId: 'run' })).some(({ eventType }) =>
              eventType.endsWith('_RESOLVED'),
            )
          )
            throw new Error('injected crash after resolution')
          return save(args)
        }
        await defineWorkflowRuntime({
          store: crashing,
          workflows: { recovery: { load: async () => workflow } },
        }).sweep({ maxScheduledRuns: 0, maxTimers: 0 })
        expect(await store.loadPendingDelivery!('run')).toBeUndefined()
        expect((await store.loadRunState('run'))!.waitingFor).toBeUndefined()
        expect(
          (await store.loadRunState('run'))!.pendingApproval,
        ).toBeUndefined()
      }
      await runtime().sweep({ maxScheduledRuns: 0, maxTimers: 0 })
      const recovered = (await store.loadRun('run'))!
      expect(recovered.status).toBe('finished')
      expect(recovered.output).toEqual(
        kind === 'signal' ? { answer: 42 } : approval,
      )
      expect((await admit()).kind).toBe('duplicate')
      const retried =
        kind === 'signal'
          ? await runtime().deliverSignal({ runId: 'run', ...delivery })
          : await runtime().deliverApproval({ runId: 'run', approval })
      expect(retried.kind).toBe('duplicate')
      await expect(conflict()).rejects.toThrow('Conflicting delivery ID reuse')
      expect(await store.loadPendingDelivery!('run')).toBeUndefined()
      const events = await store.readEvents({ runId: 'run' })
      expect(
        events.filter(
          ({ eventType }) =>
            eventType ===
            (kind === 'signal' ? 'SIGNAL_RESOLVED' : 'APPROVAL_RESOLVED'),
        ),
      ).toHaveLength(1)
    } finally {
      await client.close()
    }
  },
)

test('timer obligation survives admission and is deleted only by native consumption', async () => {
  const client = new PGlite()
  try {
    const db = drizzle(client)
    const store = createDrizzlePostgresWorkflowStore({ db })
    await store.ensureSchema()
    const workflow = createWorkflow({ id: 'timer' }).handler(async (ctx) => {
      await ctx.sleepUntil(1, { id: 'exact-timer' })
      return 'awake'
    })
    const runtime = () =>
      defineWorkflowRuntime({
        store: createDrizzlePostgresWorkflowStore({ db }),
        workflows: { timer: { load: async () => workflow } },
      })
    await runtime().startRun({ workflowId: 'timer', runId: 'timer', input: {} })
    const timers = await store.claimDueTimers({
      now: Date.now(),
      limit: 1,
      leaseOwner: 'old',
      leaseMs: 1,
    })
    expect(timers).toHaveLength(1)
    await store.deliverSignal({
      runId: 'timer',
      delivery: {
        signalId: timers[0]!.signalId,
        name: '__timer',
        payload: undefined,
      },
      now: Date.now(),
    })
    const retained = await client.query('select * from workflow_timers')
    expect(retained.rows).toHaveLength(1)
    await runtime().sweep()
    expect((await store.loadRun('timer'))!.output).toBe('awake')
    expect(
      (await client.query('select * from workflow_timers')).rows,
    ).toHaveLength(0)
    expect((await runtime().sweep()).summary.eventCount).toBe(0)
  } finally {
    await client.close()
  }
})

test('recovered signal payload is still validated by the native core', async () => {
  const client = new PGlite()
  try {
    const db = drizzle(client)
    const store = createDrizzlePostgresWorkflowStore({ db })
    await store.ensureSchema()
    const schema = {
      '~standard': {
        version: 1 as const,
        vendor: 'test',
        validate: (value: unknown) =>
          typeof value === 'number'
            ? { value }
            : { issues: [{ message: 'number required' }] },
      },
    }
    let effects = 0
    const workflow = createWorkflow({ id: 'validated' }).handler(
      async (ctx) => {
        const answer = await ctx.waitForEvent('answer', {
          id: 'validated-wait',
          schema,
        })
        await ctx.step('effect', () => {
          effects++
          return answer
        })
        return answer
      },
    )
    const runtime = () =>
      defineWorkflowRuntime({
        store: createDrizzlePostgresWorkflowStore({ db }),
        workflows: { validated: { load: async () => workflow } },
      })
    await runtime().startRun({
      workflowId: 'validated',
      runId: 'run',
      input: {},
    })
    await store.deliverSignal({
      runId: 'run',
      delivery: {
        signalId: 'invalid',
        name: 'answer',
        payload: 'not a number',
      },
      now: Date.now(),
    })
    await runtime().sweep()
    expect((await store.loadRun('run'))!.status).toBe('errored')
    expect((await store.loadRun('run'))!.error?.message).toContain(
      'schema validation',
    )
    expect(effects).toBe(0)
  } finally {
    await client.close()
  }
})

test('normal timer sweep uses native resolution', async () => {
  const client = new PGlite()
  try {
    const store = createDrizzlePostgresWorkflowStore({ db: drizzle(client) })
    await store.ensureSchema()
    const workflow = createWorkflow({ id: 'timer' }).handler(async (ctx) => {
      await ctx.sleepUntil(1, { id: 'timer-step' })
      return 'awake'
    })
    const runtime = defineWorkflowRuntime({
      store,
      workflows: { timer: { load: async () => workflow } },
    })
    await runtime.startRun({ workflowId: 'timer', runId: 'timer', input: {} })
    await runtime.sweep()
    expect((await store.loadRun('timer'))!.output).toBe('awake')
  } finally {
    await client.close()
  }
})

test('lease loss and same-owner reacquisition fence history and state writes', async () => {
  const client = new PGlite()
  try {
    const store = createDrizzlePostgresWorkflowStore({ db: drizzle(client) })
    await store.ensureSchema()
    const workflow = createWorkflow({ id: 'signal' }).handler((ctx) =>
      ctx.waitForEvent('answer', { id: 'exact' }),
    )
    const runtime = defineWorkflowRuntime({
      store,
      workflows: { signal: { load: async () => workflow } },
    })
    await runtime.startRun({ workflowId: 'signal', runId: 'run', input: {} })
    await store.deliverSignal({
      runId: 'run',
      delivery: { signalId: 'receipt', name: 'answer', payload: 42 },
      now: Date.now(),
    })
    const claim = await store.claimRun({
      runId: 'run',
      leaseOwner: 'owner',
      now: Date.now(),
      leaseMs: 30_000,
    })
    expect(claim.kind).toBe('claimed')
    if (claim.kind !== 'claimed') throw new Error('claim failed')
    const fence = { owner: 'owner', generation: claim.run.lease!.generation! }
    const state = (await store.loadRunState('run'))!
    await store.claimRun({
      runId: 'run',
      leaseOwner: 'owner',
      now: Date.now(),
      leaseMs: 30_000,
    })
    await expect(
      store.saveRunState({ state: { ...state, status: 'finished' }, fence }),
    ).rejects.toThrow('stale or expired')
    await expect(
      store.appendEvents({
        runId: 'run',
        expectedNextIndex: 1,
        events: [],
        fence,
      }),
    ).rejects.toThrow('stale or expired')
    await expect(store.saveRunState({ state })).rejects.toThrow(
      'require a runtime lease fence',
    )
    await store.releaseRunLease({ runId: 'run', leaseOwner: 'owner' })
    const expired = await store.claimRun({
      runId: 'run',
      leaseOwner: 'expired',
      now: 0,
      leaseMs: 1,
    })
    if (expired.kind !== 'claimed') throw new Error('expired claim failed')
    await expect(
      store.saveRunState({
        state,
        fence: { owner: 'expired', generation: expired.run.lease!.generation! },
      }),
    ).rejects.toThrow('stale or expired')
    await runtime.sweep()
    expect((await store.loadRun('run'))!.output).toBe(42)
  } finally {
    await client.close()
  }
})
