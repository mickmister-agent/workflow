import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { metrics } from '@opentelemetry/api'
import { LogConflictError, createWorkflow } from '@tanstack/workflow-core'
import { defineWorkflowRuntime } from '@tanstack/workflow-runtime'
import {
  S3StoreConflictError,
  S3StoreLimitError,
  createS3WorkflowStore,
} from '../src'
import { localS3 } from './transport'
import type { Attributes, MeterProvider } from '@opentelemetry/api'
import type { WorkflowExecutionStore } from '@tanstack/workflow-runtime'

const measurements: Array<{
  name: string
  value: number
  attributes?: Attributes
}> = []
const provider = {
  getMeter: () => ({
    createCounter: (name: string) => ({
      add: (value: number, attributes?: Attributes) =>
        measurements.push({ name, value, attributes }),
    }),
    createHistogram: (name: string) => ({
      record: (value: number, attributes?: Attributes) =>
        measurements.push({ name, value, attributes }),
    }),
  }),
} as unknown as MeterProvider

let transport: Awaited<ReturnType<typeof localS3>>
function fresh(extra = {}) {
  return createS3WorkflowStore({
    bucket: 'bucket',
    prefix: 'test/',
    conditionalWrites: true,
    client: {
      endpoint: transport.endpoint,
      region: 'auto',
      forcePathStyle: true,
      credentials: { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' },
    },
    ...extra,
  })
}
function runtime(store: WorkflowExecutionStore) {
  const signal = createWorkflow({ id: 'signal', version: 'v1' }).handler(
    async (ctx) => ctx.waitForEvent('go'),
  )
  const timer = createWorkflow({ id: 'timer' }).handler(async (ctx) => {
    await ctx.sleepUntil(100)
    return { awoke: true }
  })
  const approval = createWorkflow({ id: 'approval' }).handler(async (ctx) =>
    ctx.approve({ title: 'Approve?' }),
  )
  return defineWorkflowRuntime({
    store,
    telemetry: false,
    workflows: {
      signal: { load: () => Promise.resolve(signal) },
      timer: { load: () => Promise.resolve(timer) },
      approval: { load: () => Promise.resolve(approval) },
    },
  })
}
beforeEach(async () => {
  measurements.length = 0
  metrics.disable()
  metrics.setGlobalMeterProvider(provider)
  transport = await localS3()
})
afterEach(async () => {
  vi.restoreAllMocks()
  metrics.disable()
  await transport.close()
})

function requestTotals(from: number) {
  const attempts = transport.attempts.slice(from)
  return {
    get: attempts.filter((a) => a.method === 'GET' && a.key !== '').length,
    list: attempts.filter((a) => a.key === '').length,
    put: attempts.filter((a) => a.method === 'PUT').length,
    failed: attempts.filter((a) => a.status === 0 || a.status >= 400).length,
  }
}
function assertAttemptTelemetry() {
  expect(
    measurements
      .filter((m) => m.name === 'workflow.s3.request.attempts')
      .reduce((sum, m) => sum + m.value, 0),
  ).toBe(transport.attempts.length)
}

describe('S3 conditional publication over real SDK HTTP transport', () => {
  it.each(['throttle', 'conflict', 'ambiguous', 'lost-ack'] as const)(
    'keeps ordinary %s checkpoint interruption nonterminal and recovers with a fresh runtime',
    async (failure) => {
      let calls = 0
      // Model an external service with a stable idempotency key, not exactly-once
      // callback execution. Recovery of a missing checkpoint can call it again.
      const effects = new Map<string, number>()
      const workflow = createWorkflow({ id: 'effect' }).handler(async (ctx) =>
        ctx.step('effect', ({ id }) => {
          calls++
          if (!effects.has(id)) effects.set(id, 42)
          if (calls === 1) {
            if (failure === 'throttle') transport.throttlePut()
            if (failure === 'conflict') transport.conflictPut()
            if (failure === 'ambiguous') transport.ambiguousPut()
            if (failure === 'lost-ack') transport.losePut()
          }
          return effects.get(id)
        }),
      )
      const make = () =>
        defineWorkflowRuntime({
          store: fresh(),
          telemetry: false,
          workflows: { effect: { load: () => Promise.resolve(workflow) } },
        })
      const start = transport.attempts.length
      const result = await make().startRun({
        workflowId: 'effect',
        runId: 'effect',
        input: {},
      })
      const driveTotals = requestTotals(start)
      expect(result.kind).toBe(failure === 'lost-ack' ? 'completed' : 'running')
      expect((await fresh().loadRun('effect'))?.status).not.toBe('errored')
      const sweepStart = transport.attempts.length
      const recovered = await make().sweep({
        maxRecoveredRuns: 1,
        maxTimers: 0,
        maxScheduledRuns: 0,
      })
      const sweepTotals = requestTotals(sweepStart)
      expect(recovered.recovered[0]?.kind).toBe(
        failure === 'lost-ack' ? undefined : 'completed',
      )
      expect((await fresh().loadRun('effect'))?.output).toBe(42)
      expect(calls).toBe(
        failure === 'throttle' || failure === 'conflict' ? 2 : 1,
      )
      expect(effects.size).toBe(1)
      expect(
        (await fresh().readEvents({ runId: 'effect' })).filter(
          (e) => e.eventType === 'STEP_FINISHED',
        ),
      ).toHaveLength(1)
      assertAttemptTelemetry()
      const reconciled = failure === 'lost-ack'
      expect(driveTotals).toEqual({
        get: reconciled ? 12 : failure === 'ambiguous' ? 10 : 9,
        list: 0,
        put: reconciled ? 7 : 5,
        failed: failure === 'ambiguous' ? 3 : 2,
      })
      expect(sweepTotals).toEqual({
        get: reconciled ? 1 : failure === 'ambiguous' ? 13 : 14,
        list: 1,
        put: reconciled ? 0 : failure === 'ambiguous' ? 6 : 7,
        failed: 0,
      })
    },
    60000,
  )

  it.each(['checkpoint', 'heartbeat'] as const)(
    'keeps contention nonterminal when %s wins CAS',
    async (winner) => {
      const store = fresh()
      let heartbeat: Promise<unknown> | undefined
      let calls = 0
      const workflow = createWorkflow({ id: 'contention' }).handler(
        async (ctx) =>
          ctx.step('effect', async () => {
            calls++
            if (calls === 1) {
              const run = await fresh().loadRun('contention')
              transport.raceGets()
              transport.racePuts(winner)
              heartbeat = fresh()
                .heartbeatRunLease({
                  runId: 'contention',
                  leaseOwner: run!.lease!.owner,
                  leaseGeneration: run!.lease!.generation,
                  now: Date.now(),
                  leaseMs: 60000,
                })
                .catch((error: unknown) => error)
            }
            return 7
          }),
      )
      const make = (s: WorkflowExecutionStore) =>
        defineWorkflowRuntime({
          store: s,
          telemetry: false,
          workflows: { contention: { load: () => Promise.resolve(workflow) } },
        })
      const start = transport.attempts.length
      const result = await make(store).startRun({
        workflowId: 'contention',
        runId: 'contention',
        input: {},
        leaseMs: 60000,
      })
      await heartbeat
      expect(['running', 'completed']).toContain(result.kind)
      expect(
        transport.attempts.slice(start).filter((a) => a.status === 412),
      ).toHaveLength(1)
      const committed = (
        await fresh().readEvents({ runId: 'contention' })
      ).some((e) => e.eventType === 'STEP_FINISHED')
      expect(committed).toBe(winner === 'checkpoint')
      const beforeSweep = calls
      await make(fresh()).sweep({
        maxRecoveredRuns: 1,
        maxTimers: 0,
        maxScheduledRuns: 0,
      })
      expect((await fresh().loadRun('contention'))?.output).toBe(7)
      expect(calls).toBe(beforeSweep + (committed ? 0 : 1))
      assertAttemptTelemetry()
      // Includes inspection GETs above and below the drive, plus the empty sweep.
      expect(requestTotals(start)).toEqual(
        committed
          ? { get: 16, list: 1, put: 8, failed: 2 }
          : { get: 27, list: 1, put: 13, failed: 2 },
      )
    },
    60000,
  )

  it('durably rotates incompatible a behind queued b across fresh sweeps with a fixed clock', async () => {
    const now = Date.now()
    await fresh().saveRunState({
      state: {
        runId: 'a',
        workflowId: 'w',
        workflowVersion: 'v1',
        input: {},
        status: 'running',
        createdAt: 1,
        updatedAt: now,
      },
    })
    await fresh().createRun({ runId: 'b', workflowId: 'w', input: {}, now })
    const workflow = createWorkflow({ id: 'w', version: 'v2' }).handler(
      async () => {
        await Promise.resolve()
        return 'done'
      },
    )
    const make = () =>
      defineWorkflowRuntime({
        store: fresh(),
        telemetry: false,
        workflows: { w: { load: () => Promise.resolve(workflow) } },
      })
    const start = transport.attempts.length
    const first = await make().sweep({
      now,
      maxRecoveredRuns: 1,
      maxTimers: 0,
      maxScheduledRuns: 0,
    })
    const firstTotals = requestTotals(start)
    expect(first.recovered.map((r) => [r.runId, r.kind])).toEqual([
      ['a', 'running'],
    ])
    const secondStart = transport.attempts.length
    const second = await make().sweep({
      now,
      maxRecoveredRuns: 2,
      maxTimers: 0,
      maxScheduledRuns: 0,
    })
    const secondTotals = requestTotals(secondStart)
    expect(second.recovered.map((r) => [r.runId, r.kind])).toEqual([
      ['b', 'completed'],
      ['a', 'running'],
    ])
    expect((await fresh().loadRun('b'))?.output).toBe('done')
    assertAttemptTelemetry()
    expect(firstTotals).toEqual({ get: 9, list: 1, put: 3, failed: 0 })
    expect(secondTotals).toEqual({ get: 21, list: 2, put: 9, failed: 0 })
  }, 60000)

  it('creates once under a conditional race, uses fresh instances, and records exact request attempts', async () => {
    transport.raceGets()
    const args = {
      runId: 'secret-run',
      workflowId: 'secret-workflow',
      input: { secret: true },
      now: Date.now(),
    }
    const outcomes = await Promise.allSettled([
      fresh().createRun(args),
      fresh().createRun(args),
    ])
    expect(outcomes.filter((r) => r.status === 'fulfilled')).toHaveLength(1)
    expect(outcomes.find((r) => r.status === 'rejected')).toMatchObject({
      reason: expect.any(S3StoreConflictError),
    })
    expect(transport.attempts.map((a) => a.method)).toEqual([
      'GET',
      'GET',
      'PUT',
      'PUT',
    ])
    expect(
      (await fresh().createRun({ ...args, input: 'different' })).kind,
    ).toBe('existing')
    expect(await fresh().loadRun(args.runId)).toMatchObject({
      input: { secret: true },
    })
    expect(
      measurements
        .filter((m) => m.name === 'workflow.s3.request.attempts')
        .reduce((s, m) => s + m.value, 0),
    ).toBe(transport.attempts.length)
    expect(
      measurements.filter((m) => m.name === 'workflow.s3.request.conflicts'),
    ).toHaveLength(1)
    expect(
      measurements
        .filter(
          (m) =>
            m.name === 'workflow.s3.request.bytes' &&
            m.attributes?.direction === 'sent',
        )
        .reduce((s, m) => s + m.value, 0),
    ).toBe(transport.attempts.reduce((s, a) => s + a.bytes, 0))
    expect(
      measurements.filter((m) => m.name === 'workflow.s3.request.duration'),
    ).toHaveLength(transport.attempts.length)
    expect(
      measurements
        .filter(
          (m) =>
            m.name === 'workflow.s3.request.bytes' &&
            m.attributes?.direction === 'received',
        )
        .reduce((s, m) => s + m.value, 0),
    ).toBe(transport.attempts.reduce((s, a) => s + a.receivedBytes, 0))
    expect(measurements.some((m) => m.attributes?.kind === 'not_found')).toBe(
      true,
    )
    expect(JSON.stringify(measurements)).not.toMatch(
      /secret|LOCAL_ONLY|bucket|127\.0\.0\.1/,
    )
  })

  it('chooses one concurrent append for the same expected event index', async () => {
    await fresh().createRun({
      runId: 'append-race',
      workflowId: 'w',
      input: {},
      now: 0,
    })
    const event = { type: 'CUSTOM' as const, name: 'race', value: {}, ts: 1 }
    transport.raceGets()
    const outcomes = await Promise.allSettled([
      fresh().appendEvents({
        runId: 'append-race',
        expectedNextIndex: 0,
        events: [event],
      }),
      fresh().appendEvents({
        runId: 'append-race',
        expectedNextIndex: 0,
        events: [event],
      }),
    ])
    expect(outcomes.filter((r) => r.status === 'fulfilled')).toHaveLength(1)
    expect(outcomes.find((r) => r.status === 'rejected')).toMatchObject({
      reason: expect.any(S3StoreConflictError),
    })
    expect(await fresh().readEvents({ runId: 'append-race' })).toHaveLength(1)
    const puts = transport.attempts.filter((a) => a.method === 'PUT')
    expect(puts.map((p) => p.status).sort()).toEqual([200, 200, 412])
    expect(puts[1]!.at - puts[0]!.at).toBeGreaterThanOrEqual(1000)
  }, 20000)

  it('reconciles one lost PUT acknowledgement and never retries a throttle', async () => {
    transport.losePut()
    await expect(
      fresh().createRun({ runId: 'lost', workflowId: 'w', input: {}, now: 0 }),
    ).resolves.toMatchObject({ kind: 'created' })
    expect(transport.attempts.map((a) => a.method)).toEqual([
      'GET',
      'PUT',
      'GET',
    ])
    transport.throttlePut()
    await expect(
      fresh().createRun({
        runId: 'throttle',
        workflowId: 'w',
        input: {},
        now: 0,
      }),
    ).rejects.toMatchObject({ $metadata: { httpStatusCode: 503 } })
    expect(transport.attempts.slice(3).map((a) => a.method)).toEqual([
      'GET',
      'PUT',
    ])
    expect(measurements.some((m) => m.attributes?.kind === 'throttle')).toBe(
      true,
    )
  })

  it('fences old same-owner generations and expected history indices', async () => {
    const store = fresh()
    await store.createRun({
      runId: 'fence',
      workflowId: 'w',
      input: {},
      now: Date.now(),
    })
    const first = await store.claimRun({
      runId: 'fence',
      leaseOwner: 'same',
      leaseMs: 60000,
      now: Date.now(),
    })
    const second = await fresh().claimRun({
      runId: 'fence',
      leaseOwner: 'same',
      leaseMs: 60000,
      now: Date.now(),
    })
    expect(first.kind).toBe('claimed')
    expect(second.kind).toBe('claimed')
    if (first.kind !== 'claimed' || second.kind !== 'claimed')
      throw new Error('missing claim')
    const stale = { owner: 'same', generation: first.run.lease!.generation! }
    const fence = { owner: 'same', generation: second.run.lease!.generation! }
    await expect(
      store.appendEvents({
        runId: 'fence',
        fence: stale,
        expectedNextIndex: 0,
        events: [],
      }),
    ).rejects.toThrow('Stale')
    await expect(
      store.scheduleTimer({
        runId: 'fence',
        workflowId: 'w',
        signalId: 't',
        wakeAt: 0,
        now: 0,
        fence: stale,
      }),
    ).rejects.toThrow('Stale')
    await expect(
      store.heartbeatRunLease({
        runId: 'fence',
        leaseOwner: 'same',
        leaseGeneration: stale.generation,
        now: Date.now(),
        leaseMs: 60000,
      }),
    ).rejects.toThrow('Stale')
    await store.releaseRunLease({
      runId: 'fence',
      leaseOwner: 'same',
      leaseGeneration: stale.generation,
    })
    expect((await fresh().loadRun('fence'))?.lease?.generation).toBe(
      fence.generation,
    )
    await fresh().appendEvents({
      runId: 'fence',
      fence,
      expectedNextIndex: 0,
      events: [{ type: 'CUSTOM', name: 'a', value: {}, ts: 1 }],
    })
    await expect(
      fresh().appendEvents({
        runId: 'fence',
        fence,
        expectedNextIndex: 0,
        events: [],
      }),
    ).rejects.toBeInstanceOf(LogConflictError)
    expect(
      (await store.readEvents({ runId: 'fence' })).map((e) => e.eventIndex),
    ).toEqual([0])
  }, 20000)

  it('recovers admitted exact signal after interrupted drive and consumes atomically with resolution', async () => {
    expect(
      (
        await runtime(fresh()).startRun({
          workflowId: 'signal',
          runId: 'signal',
          input: {},
        })
      ).kind,
    ).toBe('paused')
    const delivery = { signalId: 'one', name: 'go', payload: { ok: true } }
    expect(
      (
        await fresh().deliverSignal({
          runId: 'signal',
          delivery,
          now: Date.now(),
        })
      ).kind,
    ).toBe('delivered')
    expect(await fresh().loadPendingDelivery!('signal')).toEqual({
      signalDelivery: delivery,
    })
    await expect(
      fresh().deliverSignal({
        runId: 'signal',
        delivery: { ...delivery, payload: 'changed' },
        now: Date.now(),
      }),
    ).rejects.toThrow('identity reused')
    transport.interruptResolution()
    const interrupted = await runtime(fresh()).sweep({
      maxScheduledRuns: 0,
      maxTimers: 0,
      maxRecoveredRuns: 1,
    })
    // The core treats failed seed persistence as an interrupted drive, not terminal failure.
    expect(interrupted.recovered[0]?.kind).toBe('running')
    expect(transport.attempts.some((a) => a.status === 503)).toBe(true)
    expect(await fresh().loadPendingDelivery!('signal')).toEqual({
      signalDelivery: delivery,
    })
    expect(
      (await fresh().readEvents({ runId: 'signal' })).some(
        (e) => e.eventType === 'SIGNAL_RESOLVED',
      ),
    ).toBe(false)
    const result = await runtime(fresh()).sweep({
      maxScheduledRuns: 0,
      maxTimers: 0,
      maxRecoveredRuns: 1,
    })
    expect(result.recovered[0]?.kind).toBe('completed')
    expect(await fresh().loadPendingDelivery!('signal')).toBeUndefined()
    const execution = await fresh().loadExecution('signal')
    expect(execution?.run.output).toEqual({ ok: true })
    expect(
      execution?.events.filter((e) => e.eventType === 'SIGNAL_RESOLVED'),
    ).toHaveLength(1)
    expect(
      (
        await fresh().deliverSignal({
          runId: 'signal',
          delivery,
          now: Date.now(),
        })
      ).kind,
    ).toBe('duplicate')
  }, 60000)

  it('replays after interruption following atomic resolution but before state save', async () => {
    await runtime(fresh()).startRun({
      workflowId: 'signal',
      runId: 'after-resolution',
      input: {},
    })
    await fresh().deliverSignal({
      runId: 'after-resolution',
      delivery: { signalId: 'reply', name: 'go', payload: 42 },
      now: Date.now(),
    })
    const crashing = fresh()
    const save = crashing.saveRunState
    crashing.saveRunState = async (args) => {
      const history = await fresh().readEvents({ runId: args.state.runId })
      if (history.some((e) => e.eventType === 'SIGNAL_RESOLVED'))
        throw new Error('injected interruption after resolution')
      return save(args)
    }
    await runtime(crashing).sweep({
      maxRecoveredRuns: 1,
      maxScheduledRuns: 0,
      maxTimers: 0,
    })
    expect(
      await fresh().loadPendingDelivery!('after-resolution'),
    ).toBeUndefined()
    expect(
      (await fresh().loadRunState('after-resolution'))?.waitingFor,
    ).toBeUndefined()
    expect((await fresh().loadRun('after-resolution'))?.status).toBe('running')
    const recovered = await runtime(fresh()).sweep({
      maxRecoveredRuns: 1,
      maxScheduledRuns: 0,
      maxTimers: 0,
    })
    expect(recovered.recovered[0]?.kind).toBe('completed')
    expect((await fresh().loadRun('after-resolution'))?.output).toBe(42)
    expect(
      (await fresh().readEvents({ runId: 'after-resolution' })).filter(
        (e) => e.eventType === 'SIGNAL_RESOLVED',
      ),
    ).toHaveLength(1)
  }, 60000)

  it('drives real runtime timer and approval recovery', async () => {
    // Future relative to real execution clock, then sweep at its persisted deadline.
    const timer = createWorkflow({ id: 'timer' }).handler(async (ctx) => {
      await ctx.sleepUntil(Date.now() + 60000)
      return 'awake'
    })
    const make = () =>
      defineWorkflowRuntime({
        store: fresh(),
        telemetry: false,
        workflows: { timer: { load: () => Promise.resolve(timer) } },
      })
    expect(
      (
        await make().startRun({
          workflowId: 'timer',
          runId: 'timer',
          input: {},
        })
      ).kind,
    ).toBe('paused')
    const state = await fresh().loadRunState('timer')
    const sweep = await make().sweep({
      now: state!.waitingFor!.deadline!,
      maxRecoveredRuns: 0,
      maxScheduledRuns: 0,
      maxTimers: 1,
    })
    expect(sweep.timers[0]?.kind).toBe('completed')
    expect(
      (
        await runtime(fresh()).startRun({
          workflowId: 'approval',
          runId: 'approval',
          input: {},
        })
      ).kind,
    ).toBe('paused')
    const paused = await fresh().loadRun('approval')
    const approval = {
      approvalId: paused!.pendingApproval!.approvalId,
      approved: true,
    }
    await fresh().deliverApproval({
      runId: 'approval',
      approval,
      now: Date.now(),
    })
    const recovered = await runtime(fresh()).sweep({
      maxRecoveredRuns: 1,
      maxTimers: 0,
      maxScheduledRuns: 0,
    })
    expect(recovered.recovered[0]?.kind).toBe('completed')
    expect(
      (await fresh().readEvents({ runId: 'approval' })).filter(
        (e) => e.eventType === 'APPROVAL_RESOLVED',
      ),
    ).toHaveLength(1)
  }, 90000)

  it('retains a timer when driver timer publication is interrupted after the pause', async () => {
    const timer = createWorkflow({ id: 'timer' }).handler(async (ctx) => {
      await ctx.sleepUntil(Date.now() + 60000)
      return 'awake'
    })
    const broken = fresh()
    broken.scheduleTimer = () =>
      Promise.reject(new Error('interrupted driver sync'))
    const make = (store: WorkflowExecutionStore) =>
      defineWorkflowRuntime({
        store,
        telemetry: false,
        workflows: { timer: { load: () => Promise.resolve(timer) } },
      })
    await expect(
      make(broken).startRun({
        workflowId: 'timer',
        runId: 'timer-crash',
        input: {},
      }),
    ).rejects.toThrow('interrupted driver sync')
    const state = await fresh().loadRunState('timer-crash')
    expect(state?.status).toBe('paused')
    const result = await make(fresh()).sweep({
      now: state!.waitingFor!.deadline!,
      maxRecoveredRuns: 0,
      maxScheduledRuns: 0,
      maxTimers: 1,
    })
    expect(result.timers[0]?.kind).toBe('completed')
  }, 60000)

  it('paginates discovery, filters inspection, retains deletion tombstones and bounds scans/bytes', async () => {
    for (const runId of ['a', 'b', 'c'])
      await fresh().createRun({ runId, workflowId: 'w', input: {}, now: 0 })
    expect((await fresh().listRuns({ limit: 2 })).map((r) => r.runId)).toEqual([
      'a',
      'b',
    ])
    expect(
      (await fresh().listRuns({ limit: 2, cursor: 'b', status: 'queued' })).map(
        (r) => r.runId,
      ),
    ).toEqual(['c'])
    expect(
      transport.attempts.filter((a) => a.method === 'GET' && a.key === ''),
    ).toHaveLength(4)
    await expect(
      fresh({ maxScanObjects: 2 }).listRuns({ limit: 1 }),
    ).rejects.toBeInstanceOf(S3StoreLimitError)
    await fresh().deleteRun('a', 'aborted')
    expect(await fresh().loadRun('a')).toBeUndefined()
    await expect(
      fresh().createRun({ runId: 'a', workflowId: 'w', input: {}, now: 0 }),
    ).rejects.toThrow('permanently deleted')
    await expect(
      fresh().createRun({
        runId: 'non-json',
        workflowId: 'w',
        input: new Date(),
        now: 0,
      }),
    ).rejects.toThrow('non-plain JSON')
    await expect(
      fresh({ maxObjectBytes: 1024 }).createRun({
        runId: 'large',
        workflowId: 'w',
        input: 'x'.repeat(2000),
        now: 0,
      }),
    ).rejects.toBeInstanceOf(S3StoreLimitError)
  }, 20000)

  it('rejects expiry after pacing and recovers stale leases without same-process authority', async () => {
    await fresh().createRun({
      runId: 'expiry',
      workflowId: 'w',
      input: {},
      now: 0,
    })
    const claim = await fresh().claimRun({
      runId: 'expiry',
      leaseOwner: 'old',
      now: Date.now(),
      leaseMs: 500,
    })
    if (claim.kind !== 'claimed') throw new Error('claim failed')
    await expect(
      fresh().appendEvents({
        runId: 'expiry',
        expectedNextIndex: 0,
        fence: { owner: 'old', generation: claim.run.lease!.generation! },
        events: [{ type: 'CUSTOM', ts: 0, name: 'expired', value: {} }],
      }),
    ).rejects.toThrow('expired')
    expect(await fresh().readEvents({ runId: 'expiry' })).toEqual([])
    const recovered = await fresh().claimStaleRuns({
      now: Date.now(),
      limit: 1,
      leaseOwner: 'new',
      leaseMs: 60000,
    })
    expect(recovered[0]?.lease.generation).toBe(2)
    expect(recovered[0]?.lease.owner).toBe('new')
  }, 20000)

  it('drives allow schedule buckets through the real runtime', async () => {
    const scheduled = createWorkflow({ id: 'scheduled' }).handler(
      async (ctx) => {
        await Promise.resolve()
        return ctx.input
      },
    )
    await fresh().upsertSchedule({
      scheduleId: 'every',
      workflowId: 'scheduled',
      schedule: { kind: 'interval', everyMs: 100 },
      overlapPolicy: 'allow',
      input: { scheduled: true },
      nextFireAt: 100,
      enabled: true,
      now: 0,
    })
    const make = () =>
      defineWorkflowRuntime({
        store: fresh(),
        telemetry: false,
        workflows: { scheduled: { load: () => Promise.resolve(scheduled) } },
      })
    const result = await make().sweep({
      now: 100,
      maxRecoveredRuns: 0,
      maxTimers: 0,
      maxScheduledRuns: 1,
    })
    expect(result.scheduled[0]?.kind).toBe('completed')
    expect((await fresh().loadRun('scheduled:every:100'))?.output).toEqual({
      scheduled: true,
    })
    expect(
      (
        await make().sweep({
          now: 200,
          maxRecoveredRuns: 0,
          maxTimers: 0,
          maxScheduledRuns: 1,
        })
      ).scheduled,
    ).toEqual([])
  }, 30000)

  it('materializes allow-only schedules with durable started buckets and rejects unsupported overlap', async () => {
    const definition = {
      scheduleId: 's',
      workflowId: 'signal',
      schedule: { kind: 'interval' as const, everyMs: 100 },
      overlapPolicy: 'allow' as const,
      input: {},
      nextFireAt: 100,
      enabled: true,
      now: 0,
    }
    await expect(
      fresh().upsertSchedule({ ...definition, overlapPolicy: 'skip' }),
    ).rejects.toThrow('Only allow')
    await fresh().upsertSchedule(definition)
    const args = { now: 100, limit: 1, leaseOwner: 'a', leaseMs: 100 }
    const [bucket] = await fresh().claimDueScheduleBuckets(args)
    expect(bucket?.runId).toBe('signal:s:100')
    expect(
      await fresh().claimDueScheduleBuckets({ ...args, leaseOwner: 'b' }),
    ).toEqual([])
    await fresh().markScheduleBucketStarted({
      scheduleId: 's',
      bucketId: '100',
      runId: bucket!.runId,
      now: 100,
    })
    expect(
      await fresh().claimDueScheduleBuckets({ ...args, now: 201 }),
    ).toEqual([])
  }, 20000)
})
