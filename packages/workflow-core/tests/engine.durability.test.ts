/**
 * Replay-from-log correctness across a simulated process restart.
 * Pins:
 *   - Step fns are NOT re-executed on replay; the recorded result is
 *     delivered instead.
 *   - State reconstructs deterministically from `initialize` +
 *     user-code mutations re-run through replay.
 *   - workflow_version_mismatch is raised when the persisted version
 *     doesn't match the current workflow's version and no
 *     previousVersions entry covers it.
 */
import { describe, expect, it } from 'vitest'
import { z } from 'zod'
import { createWorkflow, inMemoryRunStore, runWorkflow } from '../src'
import {
  collect,
  findApprovalId,
  findRunId,
  simulateRestart,
} from './test-utils'

describe('engine durability', () => {
  it.each(['propagated', 'caught', 'replaced', 'aborted'])(
    'does not terminalize a %s storage rejection after a successful effect',
    async (mode) => {
      const store = inMemoryRunStore()
      const append = store.appendEvent
      let interrupt = true
      let calls = 0
      let laterCalls = 0
      const abort = new AbortController()
      store.appendEvent = async (id, index, event) => {
        if (interrupt && event.type === 'STEP_FINISHED') {
          if (mode === 'aborted') abort.abort()
          throw new Error('storage unavailable')
        }
        return append(id, index, event)
      }
      const workflow = createWorkflow({ id: 'storage' }).handler(
        async (ctx) => {
          try {
            return await ctx.step('effect', () => ++calls)
          } catch (error) {
            if (mode === 'caught') {
              // A swallowed storage rejection must not start another effect.
              await ctx.step('later', () => ++laterCalls).catch(() => undefined)
              return 'fallback'
            }
            if (mode === 'replaced') throw new Error('application wrapper')
            throw error
          }
        },
      )
      const events = await collect(
        runWorkflow({
          workflow,
          input: {},
          runId: 'storage',
          runStore: store,
          signal: abort.signal,
        }),
      )
      expect(
        events.some(
          (e) => e.type === 'RUN_ERRORED' || e.type === 'RUN_FINISHED',
        ),
      ).toBe(false)
      expect((await store.getRunState('storage'))?.status).toBe('running')
      expect(await store.getEvents('storage')).toEqual([])
      expect(laterCalls).toBe(0)
      interrupt = false
      const recovered = await collect(
        runWorkflow({
          workflow,
          runId: 'storage',
          recover: true,
          runStore: store,
        }),
      )
      expect(recovered.some((e) => e.type === 'RUN_FINISHED')).toBe(true)
      expect(calls).toBe(2) // missing checkpoint permits replay, not exactly-once effects
    },
  )

  it('does not save an application error when pause state storage fails', async () => {
    const store = inMemoryRunStore()
    const save = store.setRunState
    store.setRunState = async (id, state) => {
      if (state.status === 'paused') throw new Error('pause write unavailable')
      return save(id, state)
    }
    const workflow = createWorkflow({ id: 'pause-storage' }).handler((ctx) =>
      ctx.waitForEvent('go'),
    )
    const events = await collect(
      runWorkflow({
        workflow,
        input: {},
        runId: 'pause-storage',
        runStore: store,
      }),
    )
    expect(events.some((e) => e.type === 'RUN_ERRORED')).toBe(false)
    expect((await store.getRunState('pause-storage'))?.status).toBe('running')
  })

  it('recovers an interrupted running execution from checkpoints', async () => {
    let firstExecutions = 0
    let secondExecutions = 0
    let interrupt = true
    const wf = createWorkflow({ id: 'recover' }).handler(async (ctx) => {
      const first = await ctx.step('first', () => ++firstExecutions)
      if (interrupt) await ctx.approve({ title: 'interrupt here' })
      const second = await ctx.step('second', () => ++secondExecutions)
      return { first, second }
    })

    const store = inMemoryRunStore()
    const phase1 = await collect(
      runWorkflow({ workflow: wf, input: {}, runStore: store }),
    )
    const runId = findRunId(phase1)
    const interruptedState = await store.getRunState(runId)
    expect(interruptedState).toBeDefined()
    await store.setRunState(runId, {
      ...interruptedState!,
      status: 'running',
      pendingApproval: undefined,
    })

    interrupt = false
    simulateRestart(store)
    const phase2 = await collect(
      runWorkflow({ workflow: wf, runId, recover: true, runStore: store }),
    )

    expect(firstExecutions).toBe(1)
    expect(secondExecutions).toBe(1)
    expect(phase2.find((event) => event.type === 'RUN_FINISHED')).toMatchObject(
      {
        output: { first: 1, second: 1 },
      },
    )
  })

  it('does not re-execute step fns on replay', async () => {
    let aCount = 0
    let bCount = 0
    const wf = createWorkflow({ id: 'no-reexec' }).handler(async (ctx) => {
      const a = await ctx.step('a', () => {
        aCount++
        return 1
      })
      const b = await ctx.step('b', () => {
        bCount++
        return 2
      })
      await ctx.approve({ title: 'go?' })
      return { a, b }
    })

    const store = inMemoryRunStore()
    const phase1 = await collect(
      runWorkflow({ workflow: wf, input: {}, runStore: store }),
    )
    const runId = findRunId(phase1)
    expect(aCount).toBe(1)
    expect(bCount).toBe(1)

    simulateRestart(store)

    const phase2 = await collect(
      runWorkflow({
        workflow: wf,
        runId,
        approval: { approvalId: findApprovalId(phase1), approved: true },
        runStore: store,
      }),
    )

    // Replay must short-circuit both step yields without re-invoking
    // either fn.
    expect(aCount).toBe(1)
    expect(bCount).toBe(1)
    expect(phase2.find((e) => e.type === 'RUN_FINISHED')).toMatchObject({
      output: { a: 1, b: 2 },
    })
  })

  it('reconstructs state from initialize + handler mutations through replay', async () => {
    const wf = createWorkflow({
      id: 'state-replay',
      input: z.object({ seed: z.number() }),
      state: z.object({ counter: z.number().default(0) }),
      initialize: ({ input }) => ({ counter: input.seed }),
    }).handler(async (ctx) => {
      ctx.state.counter += 10
      const bump = await ctx.step('bump', () => 5)
      ctx.state.counter += bump
      await ctx.approve({ title: 'go?' })
      return { final: ctx.state.counter }
    })

    const store = inMemoryRunStore()
    const phase1 = await collect(
      runWorkflow({
        workflow: wf,
        input: { seed: 100 },
        runStore: store,
      }),
    )
    const runId = findRunId(phase1)

    simulateRestart(store)

    const phase2 = await collect(
      runWorkflow({
        workflow: wf,
        runId,
        approval: { approvalId: findApprovalId(phase1), approved: true },
        runStore: store,
      }),
    )

    // After replay reconstructs state, the final returned value
    // reflects the same arithmetic (100 + 10 + 5 = 115).
    expect(phase2.find((e) => e.type === 'RUN_FINISHED')).toMatchObject({
      output: { final: 115 },
    })
  })

  it('refuses resume when the workflow version drifts (no previousVersions)', async () => {
    const v1 = createWorkflow({
      id: 'drifting',
      version: 'v1',
    }).handler(async (ctx) => {
      await ctx.step('a', () => 1)
      await ctx.approve({ title: 'go?' })
      return {}
    })

    const v2 = createWorkflow({
      id: 'drifting',
      version: 'v2',
    }).handler(async (ctx) => {
      await ctx.step('a-renamed', () => 1)
      await ctx.approve({ title: 'go?' })
      return {}
    })

    const store = inMemoryRunStore()
    const phase1 = await collect(
      runWorkflow({ workflow: v1, input: {}, runStore: store }),
    )
    const runId = findRunId(phase1)

    simulateRestart(store)

    const phase2 = await collect(
      runWorkflow({
        workflow: v2,
        runId,
        approval: { approvalId: findApprovalId(phase1), approved: true },
        runStore: store,
      }),
    )

    expect(phase2.find((e) => e.type === 'RUN_ERRORED')).toMatchObject({
      code: 'workflow_version_mismatch',
    })
  })

  it('routes a versioned run to its matching previousVersions entry', async () => {
    const v1 = createWorkflow({
      id: 'migrating',
      version: 'v1',
      output: z.object({ source: z.string() }),
    }).handler(async (ctx) => {
      await ctx.approve({ title: 'go?' })
      return { source: 'v1' }
    })

    const v2 = createWorkflow({
      id: 'migrating',
      version: 'v2',
      output: z.object({ source: z.string() }),
    })
      .previousVersions([v1])
      .handler(async (ctx) => {
        await ctx.approve({ title: 'go?' })
        return { source: 'v2' }
      })

    const store = inMemoryRunStore()
    // Start under v1.
    const phase1 = await collect(
      runWorkflow({ workflow: v1, input: {}, runStore: store }),
    )
    const runId = findRunId(phase1)

    simulateRestart(store)

    // Resume by handing the engine the CURRENT workflow (v2). v2's
    // `previousVersions` includes v1, so the engine should route the
    // resume to v1's handler.
    const phase2 = await collect(
      runWorkflow({
        workflow: v2,
        runId,
        approval: { approvalId: findApprovalId(phase1), approved: true },
        runStore: store,
      }),
    )

    expect(phase2.find((e) => e.type === 'RUN_FINISHED')).toMatchObject({
      output: { source: 'v1' },
    })
  })
})
