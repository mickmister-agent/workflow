import { PGlite } from '@electric-sql/pglite'
import { drizzle } from 'drizzle-orm/pglite'
import { createWorkflow } from '@tanstack/workflow-core'
import { defineWorkflowRuntime } from '@tanstack/workflow-runtime'
import { expect, test } from 'vitest'
import { createDrizzlePostgresWorkflowStore } from '../src'
import type { SaveRunStateArgs } from '@tanstack/workflow-runtime'

test.each([
  ['finished', false],
  ['errored', false],
  ['finished', true],
  ['errored', true],
] as const)(
  'stale %s save preserves replacement (same owner %s)',
  async (status, sameOwner) => {
    const client = new PGlite()
    try {
      const store = createDrizzlePostgresWorkflowStore({ db: drizzle(client) })
      await store.ensureSchema()
      let entered!: () => void, release!: () => void
      const barrier = new Promise<void>((r) => (entered = r))
      const gate = new Promise<void>((r) => (release = r))
      let armed = false
      const intercepted = {
        ...store,
        async saveRunState(args: SaveRunStateArgs) {
          if (armed && args.state.status === status) {
            entered()
            await gate
          }
          return store.saveRunState(args)
        },
      }
      const workflow = createWorkflow({ id: 'race' }).handler(async (ctx) => {
        const answer = await ctx.waitForEvent('answer', { id: 'exact' })
        if (status === 'errored') throw new Error('handler error')
        return answer
      })
      const runtime = defineWorkflowRuntime({
        store: intercepted,
        workflows: { race: { load: () => Promise.resolve(workflow) } },
      })
      await runtime.startRun({ workflowId: 'race', runId: 'run', input: {} })
      armed = true
      const old = runtime.deliverSignal({
        runId: 'run',
        name: 'answer',
        signalId: 'receipt',
        payload: 42,
        leaseOwner: 'old',
        leaseMs: 60000,
      })
      await Promise.race([
        barrier,
        old.then(() => {
          throw new Error('barrier not reached')
        }),
      ])
      const replacement = await store.claimRun({
        runId: 'run',
        leaseOwner: sameOwner ? 'old' : 'new',
        now: Date.now() + 120000,
        leaseMs: 60000,
      })
      expect(replacement.kind).toBe('claimed')
      release()
      await old.catch(() => undefined)
      const run = await store.loadRun('run')
      const state = await store.loadRunState('run')
      expect(run!.status).toBe('running')
      expect(state!.status).toBe('running')
      if (replacement.kind !== 'claimed')
        throw new Error('replacement not claimed')
      expect(run!.lease).toEqual(replacement.run.lease)
      await store.saveRunState({
        state: state!,
        fence: {
          owner: replacement.run.lease!.owner,
          generation: replacement.run.lease!.generation!,
        },
      })
    } finally {
      await client.close()
    }
  },
)

test('heartbeat cannot renew stale generations or revive expired leases', async () => {
  const client = new PGlite()
  try {
    const store = createDrizzlePostgresWorkflowStore({ db: drizzle(client) })
    await store.ensureSchema()
    await store.createRun({
      runId: 'run',
      workflowId: 'lease',
      input: {},
      now: 0,
    })
    const first = await store.claimRun({
      runId: 'run',
      leaseOwner: 'same',
      now: 100,
      leaseMs: 100,
    })
    const second = await store.claimRun({
      runId: 'run',
      leaseOwner: 'same',
      now: 110,
      leaseMs: 100,
    })
    if (first.kind !== 'claimed' || second.kind !== 'claimed')
      throw new Error('claim failed')
    await store.heartbeatRunLease({
      runId: 'run',
      leaseOwner: 'same',
      leaseGeneration: first.run.lease!.generation,
      now: 120,
      leaseMs: 1000,
    })
    expect((await store.loadRun('run'))!.lease).toEqual(second.run.lease)
    await store.heartbeatRunLease({
      runId: 'run',
      leaseOwner: 'same',
      leaseGeneration: second.run.lease!.generation,
      now: 120,
      leaseMs: 100,
    })
    expect((await store.loadRun('run'))!.lease!.expiresAt).toBe(220)
    await store.heartbeatRunLease({
      runId: 'run',
      leaseOwner: 'same',
      leaseGeneration: second.run.lease!.generation,
      now: 220,
      leaseMs: 1000,
    })
    expect((await store.loadRun('run'))!.lease!.expiresAt).toBe(220)
    // Legacy owner-only renewals also cannot revive an expired claim.
    await store.heartbeatRunLease({
      runId: 'run',
      leaseOwner: 'same',
      now: 221,
      leaseMs: 1000,
    })
    expect((await store.loadRun('run'))!.lease!.expiresAt).toBe(220)
  } finally {
    await client.close()
  }
})

test('stale native timer synchronization cannot publish for a replacement generation', async () => {
  const client = new PGlite()
  try {
    const store = createDrizzlePostgresWorkflowStore({ db: drizzle(client) })
    await store.ensureSchema()
    let entered!: () => void, release!: () => void
    const barrier = new Promise<void>((r) => (entered = r))
    const gate = new Promise<void>((r) => (release = r))
    const intercepted = {
      ...store,
      async scheduleTimer(args: Parameters<typeof store.scheduleTimer>[0]) {
        entered()
        await gate
        return store.scheduleTimer(args)
      },
    }
    const workflow = createWorkflow({ id: 'timer-race' }).handler(
      async (ctx) => {
        await ctx.sleepUntil(100, { id: 'exact-timer' })
        return 'done'
      },
    )
    const runtime = defineWorkflowRuntime({
      store: intercepted,
      workflows: { 'timer-race': { load: () => Promise.resolve(workflow) } },
    })
    const old = runtime.startRun({
      workflowId: 'timer-race',
      runId: 'run',
      input: {},
      leaseOwner: 'same',
      leaseMs: 60000,
    })
    const outcome = old.then(
      (value) => ({ value }),
      (error) => ({ error }),
    )
    await Promise.race([
      barrier,
      outcome.then(() => {
        throw new Error('timer barrier not reached')
      }),
    ])
    const replacement = await store.claimRun({
      runId: 'run',
      leaseOwner: 'same',
      now: Date.now(),
      leaseMs: 60000,
    })
    if (replacement.kind !== 'claimed')
      throw new Error('replacement not claimed')
    release()
    expect(await outcome).toHaveProperty('error')
    expect(
      (await client.query('select * from workflow_timers')).rows,
    ).toHaveLength(0)
    expect((await store.loadRun('run'))!.lease).toEqual(replacement.run.lease)
    const fence = {
      owner: 'same',
      generation: replacement.run.lease!.generation!,
    }
    await store.scheduleTimer({
      runId: 'run',
      workflowId: 'timer-race',
      wakeAt: 100,
      signalId: 'replacement',
      now: Date.now(),
      fence,
    })
    expect(
      (await client.query('select * from workflow_timers')).rows,
    ).toHaveLength(1)
  } finally {
    await client.close()
  }
})

test('sweep loader failure cleanup preserves a same-owner replacement', async () => {
  const client = new PGlite()
  try {
    const store = createDrizzlePostgresWorkflowStore({ db: drizzle(client) })
    await store.ensureSchema()
    await store.createRun({
      runId: 'run',
      workflowId: 'missing',
      input: {},
      now: 0,
    })
    await store.claimRun({
      runId: 'run',
      leaseOwner: 'expired',
      now: 0,
      leaseMs: 1,
    })
    let replacement: Awaited<ReturnType<typeof store.claimRun>> | undefined
    const runtime = defineWorkflowRuntime({
      store,
      workflows: {
        missing: {
          load: async () => {
            replacement = await store.claimRun({
              runId: 'run',
              leaseOwner: 'same',
              now: Date.now(),
              leaseMs: 60000,
            })
            throw new Error('loader failed')
          },
        },
      },
    })
    await expect(
      runtime.sweep({ leaseOwner: 'same', maxScheduledRuns: 0, maxTimers: 0 }),
    ).rejects.toThrow('loader failed')
    if (replacement?.kind !== 'claimed')
      throw new Error('replacement not claimed')
    expect((await store.loadRun('run'))!.lease).toEqual(replacement.run.lease)
  } finally {
    await client.close()
  }
})

test('native heartbeat carries its claim generation across same-owner replacement', async () => {
  const client = new PGlite()
  let release!: () => void
  const gate = new Promise<void>((r) => (release = r))
  try {
    const store = createDrizzlePostgresWorkflowStore({ db: drizzle(client) })
    await store.ensureSchema()
    let checked!: () => void
    const barrier = new Promise<void>((r) => (checked = r))
    let replacement: Awaited<ReturnType<typeof store.claimRun>> | undefined
    let heartbeatArgs: Parameters<typeof store.heartbeatRunLease>[0] | undefined
    let afterHeartbeat: Awaited<ReturnType<typeof store.loadRun>>
    const intercepted = {
      ...store,
      async heartbeatRunLease(
        args: Parameters<typeof store.heartbeatRunLease>[0],
      ) {
        if (!replacement) {
          heartbeatArgs = args
          replacement = await store.claimRun({
            runId: 'run',
            leaseOwner: 'same',
            now: Date.now(),
            leaseMs: 60000,
          })
          await store.heartbeatRunLease(args)
          afterHeartbeat = await store.loadRun('run')
          checked()
        }
      },
    }
    const workflow = createWorkflow({ id: 'heartbeat-race' }).handler((ctx) =>
      ctx.step('blocked', async () => {
        await gate
        return 'done'
      }),
    )
    const runtime = defineWorkflowRuntime({
      store: intercepted,
      workflows: {
        'heartbeat-race': { load: () => Promise.resolve(workflow) },
      },
    })
    const old = runtime.startRun({
      workflowId: 'heartbeat-race',
      runId: 'run',
      input: {},
      leaseOwner: 'same',
      leaseMs: 3000,
    })
    await Promise.race([
      barrier,
      old.then(() => {
        throw new Error('heartbeat not reached')
      }),
    ])
    if (replacement?.kind !== 'claimed')
      throw new Error('replacement not claimed')
    expect(heartbeatArgs!.leaseGeneration).toBe(
      replacement.run.lease!.generation! - 1,
    )
    expect(afterHeartbeat!.lease).toEqual(replacement.run.lease)
    release()
    await old
    expect((await store.loadRun('run'))!.lease).toEqual(replacement.run.lease)
  } finally {
    release()
    await client.close()
  }
})
