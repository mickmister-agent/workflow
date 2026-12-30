import assert from 'node:assert/strict'
import { metrics } from '@opentelemetry/api'
import { createWorkflow } from '@tanstack/workflow-core'
import { defineWorkflowRuntime } from '@tanstack/workflow-runtime'
import { createS3WorkflowStore } from '../dist/index.js'
import { recorder } from './metrics.mjs'

// Only the parent supplies configuration over private IPC, never argv/stdout.
process.once('message', async ({ config, action, args }) => {
  const recorded = recorder()
  metrics.setGlobalMeterProvider(recorded.provider)
  const store = createS3WorkflowStore({
    bucket: config.bucket,
    prefix: config.prefix,
    conditionalWrites: true,
    client: {
      endpoint: config.endpoint,
      region: 'auto',
      forcePathStyle: true,
      credentials: config.credentials,
    },
  })
  const start = performance.now()
  const send = (message) =>
    new Promise((resolve) => process.send(message, resolve))
  const finish = async (value) => {
    await send({
      kind: 'done',
      value,
      metrics: recorded.snapshot(),
      latencyMs: performance.now() - start,
    })
    process.disconnect()
  }
  try {
    const signal = createWorkflow({
      id: 'qualification-signal',
      version: 'v1',
    }).handler(async (ctx) => {
      const original = await ctx.step('original', () => ({
        runId: ctx.runId,
        preserved: true,
      }))
      const answer = await ctx.waitForEvent('answer')
      return { original, answer }
    })
    const timer = createWorkflow({
      id: 'qualification-timer',
      version: 'v1',
    }).handler(async (ctx) => {
      await ctx.sleepUntil(ctx.input.wakeAt)
      return { awake: true }
    })
    const crash = createWorkflow({
      id: 'qualification-crash',
      version: 'v1',
    }).handler(async (ctx) => {
      await ctx.step('checkpoint', () => 'preserved')
      return ctx.step('interrupted', async () => {
        if (action === 'crash') {
          await send({ kind: 'ready', metrics: recorded.snapshot() })
          await new Promise((resolve) => process.once('message', resolve)) // Keep IPC referenced until parent kills; no cleanup hook.
        }
        return 'recovered'
      })
    })
    const runtime = defineWorkflowRuntime({
      store,
      telemetry: false,
      workflows: Object.fromEntries(
        [signal, timer, crash].map((workflow) => [
          workflow.id,
          { load: async () => workflow },
        ]),
      ),
    })
    if (action === 'start' || action === 'crash') {
      await finish(
        await runtime.startRun({
          ...args,
          leaseMs: action === 'crash' ? 15000 : 120000,
        }),
      )
    } else if (action === 'answer') {
      const before = await store.loadExecution(args.runId)
      const result = await store.deliverSignal({
        runId: args.runId,
        delivery: args.delivery,
        now: Date.now(),
      })
      assert.equal(result.kind, 'delivered')
      assert.deepEqual(await store.loadPendingDelivery(args.runId), {
        signalDelivery: args.delivery,
      })
      assert.deepEqual(
        await store.readEvents({ runId: args.runId }),
        before.events,
      )
      await finish({
        before,
        pending: await store.loadPendingDelivery(args.runId),
      })
    } else if (action === 'sweep') {
      await finish(
        await runtime.sweep({
          maxScheduledRuns: 0,
          maxTimers: 0,
          maxRecoveredRuns: 1,
          leaseMs: 120000,
          ...args,
        }),
      )
    } else if (action === 'inspect') {
      await finish({
        execution: await store.loadExecution(args.runId),
        pending: await store.loadPendingDelivery(args.runId),
        state: await store.loadRunState(args.runId),
      })
    } else if (action === 'stale-owner') {
      await store.createRun({
        runId: args.runId,
        workflowId: 'qualification-signal',
        workflowVersion: 'v1',
        input: {},
        now: Date.now(),
      })
      const claimed = await store.claimRun({
        runId: args.runId,
        leaseOwner: 'old-process',
        leaseMs: 5000,
        now: Date.now(),
      })
      assert.equal(claimed.kind, 'claimed')
      const lease = claimed.run.lease
      await send({ kind: 'ready', lease, metrics: recorded.snapshot() })
      await new Promise((resolve) => process.once('message', resolve))
      const before = await store.loadExecution(args.runId)
      const fence = { owner: lease.owner, generation: lease.generation }
      await assert.rejects(
        store.appendEvents({
          runId: args.runId,
          fence,
          expectedNextIndex: before.events.length,
          events: [
            { type: 'CUSTOM', name: 'stale', value: {}, ts: Date.now() },
          ],
        }),
        /Stale/,
      )
      await assert.rejects(
        store.saveRunState({
          state: {
            runId: args.runId,
            workflowId: 'qualification-signal',
            input: {},
            status: 'finished',
            output: 'stale',
          },
          fence,
        }),
        /Stale/,
      )
      await assert.rejects(
        store.heartbeatRunLease({
          runId: args.runId,
          leaseOwner: lease.owner,
          leaseGeneration: lease.generation,
          now: Date.now(),
          leaseMs: 120000,
        }),
        /Stale/,
      )
      await store.releaseRunLease({
        runId: args.runId,
        leaseOwner: lease.owner,
        leaseGeneration: lease.generation,
      })
      assert.deepEqual(await store.loadExecution(args.runId), before)
      await finish({ staleWritesRejected: 3, replacementUnchanged: true })
    } else throw new Error('Unknown qualification action')
  } catch {
    // Error objects from SDKs/assertions can contain endpoints, headers or payloads.
    await send({
      kind: 'failed',
      metrics: recorded.snapshot(),
      latencyMs: performance.now() - start,
    })
    process.disconnect()
    process.exitCode = 1
  }
})
