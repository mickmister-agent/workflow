import assert from 'node:assert/strict'
import { test } from 'node:test'
import { spawn } from 'node:child_process'
import { realpathSync, readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { createWorkflow, runWorkflow } from '@tanstack/workflow-core'
import { createRunStoreAdapter, defineWorkflowRuntime } from '@tanstack/workflow-runtime'
import { createS3WorkflowStore } from './adapter.ts'
import { localS3 } from './transport.ts'
import { claimScoped } from './boundary.ts'

const require = createRequire(import.meta.url)
for (const [name, version] of Object.entries({
  '@tanstack/workflow-core': '0.0.5', '@tanstack/workflow-runtime': '0.0.4',
})) {
  const path = realpathSync(require.resolve(`${name}/package.json`))
  assert.ok(path.startsWith(`${process.cwd()}/node_modules/.pnpm/`), path)
  assert.equal(JSON.parse(readFileSync(path, 'utf8')).version, version)
  console.log(`RESOLVED ${name}@${version}: ${path}`)
}

export function fresh(endpoint: string) {
  return createS3WorkflowStore({
    bucket: 'bucket', prefix: 'compat/', conditionalWrites: true,
    writeIntervalMs: 1000,
    client: { endpoint, region: 'auto', forcePathStyle: true,
      credentials: { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' } },
  })
}
function runtime(store: any, workflow: any) {
  return defineWorkflowRuntime({ store, telemetry: false,
    workflows: { [workflow.id]: { load: async () => workflow } } })
}
async function collect(options: any) {
  const events = []
  for await (const event of runWorkflow({ ...options, telemetry: false })) events.push(event)
  return events
}
async function fixture(fn: (transport: Awaited<ReturnType<typeof localS3>>) => Promise<void>) {
  const transport = await localS3()
  try { await fn(transport) } finally { await transport.close() }
}

test('unchanged 8f1afda adapter fails at first claimed runtime write', () => fixture(async t => {
  const base = fresh(t.endpoint)
  let calls = 0
  const workflow = createWorkflow({ id: 'direct' }).handler(async ctx => ctx.step('effect', () => ++calls))
  const result = await runtime(base, workflow).startRun({ workflowId: 'direct', runId: 'direct', input: {} })
  assert.equal(result.kind, 'running') // core swallows the failed initial state write
  await assert.rejects(base.saveRunState({ state: { runId: 'direct' } } as any),
    /Runtime write requires a generation fence/)
  assert.equal(calls, 0)
  const run = await base.loadRun('direct')
  assert.equal(run?.status, 'running')
  assert.ok(run?.lease, 'unmodified runtime release omitted generation and did not release')
  await assert.rejects(base.heartbeatRunLease({ runId: 'direct', leaseOwner: run!.lease!.owner,
    now: Date.now(), leaseMs: 60_000 }), /Stale or expired lease generation/)
}))

test('one adapter per drive binds claim generation and runs official runtime', () => fixture(async t => {
  const base = fresh(t.endpoint)
  const workflow = createWorkflow({ id: 'simple' }).handler(async ctx => ctx.step('value', () => 42))
  const result = await runtime(claimScoped(base), workflow).startRun({
    workflowId: 'simple', runId: 'simple', input: {}, leaseMs: 60_000,
  })
  assert.equal(result.kind, 'completed')
  assert.equal((await base.loadRun('simple'))?.output, 42)
  assert.equal((await base.loadRun('simple'))?.lease, undefined)
}))

test('claim-scoped generation rejects stale writes after same-owner takeover', () => fixture(async t => {
  const base = fresh(t.endpoint)
  await base.createRun({ runId: 'takeover', workflowId: 'takeover', input: {}, now: Date.now() })
  const old = claimScoped(base)
  const newer = claimScoped(fresh(t.endpoint))
  const args = { runId: 'takeover', leaseOwner: 'same-owner', leaseMs: 1800, now: Date.now() }
  assert.equal((await old.claimRun(args)).kind, 'claimed')
  await new Promise(resolve => setTimeout(resolve, 1900))
  const claim = await newer.claimRun({ ...args, leaseMs: 60_000, now: Date.now() })
  assert.equal(claim.kind, 'claimed')
  const eventsBefore = await base.readEvents({ runId: 'takeover' })
  await assert.rejects(old.appendEvents({ runId: 'takeover', expectedNextIndex: 0,
    events: [{ type: 'CUSTOM', name: 'stale', value: true, ts: Date.now() }] }), /Stale or expired/)
  await assert.rejects(old.saveRunState({ state: { ...claim.run, status: 'finished', output: 'stale' } }), /Stale or expired/)
  await assert.rejects(old.heartbeatRunLease({ ...args, now: Date.now() }), /Stale or expired/)
  await old.releaseRunLease(args)
  assert.equal((await base.loadRun('takeover'))?.lease?.generation, claim.run.lease.generation)
  assert.deepEqual(await base.readEvents({ runId: 'takeover' }), eventsBefore)
  await assert.rejects(old.claimRun({ ...args, now: Date.now() }), /One successful claim/)
  await newer.appendEvents({ runId: 'takeover', expectedNextIndex: 0,
    events: [{ type: 'CUSTOM', name: 'current', value: true, ts: Date.now() }] })
  assert.equal((await base.readEvents({ runId: 'takeover' })).length, 1)
}))

for (const kind of ['signal', 'approval'] as const) {
  test(`${kind}: exact durable inbox survives admitted child SIGKILL; public core resumes`, () => fixture(async t => {
    const base = fresh(t.endpoint)
    let downstream = 0
    const workflow = createWorkflow({ id: kind, version: 'v1' }).handler(async ctx => {
      const answer = kind === 'signal'
        ? await ctx.waitForEvent('answer', { id: 'question' })
        : await ctx.approve({ title: 'Proceed?', id: 'permission' })
      downstream++
      return answer
    })
    const first = await runtime(claimScoped(base), workflow).startRun({
      workflowId: kind, runId: kind, input: {}, leaseMs: 60_000,
    })
    assert.equal(first.kind, 'paused')
    const paused = await base.loadRun(kind)
    const envelope = kind === 'signal'
      ? { signalDelivery: { signalId: 'answer-1', name: 'answer', stepId: 'question',
          payload: { text: 'exact answer: ☃', nested: [false, 0, null] }, meta: { source: 'local-test' } } }
      : { approval: { approvalId: paused!.pendingApproval!.approvalId, approved: true,
          feedback: 'exact approval: ☃', meta: { source: 'local-test' } } }
    // The child performs admission through real SDK HTTP then dies before any
    // core/runtime drive, resolution checkpoint, or in-memory handoff.
    const child = spawn(process.execPath, ['--import', 'tsx', 'admit-child.ts', t.endpoint, kind, JSON.stringify(envelope)],
      { cwd: process.cwd(), stdio: ['ignore', 'inherit', 'inherit'] })
    const exit = await new Promise<{ code: number | null; signal: string | null }>((resolve, reject) => {
      child.on('error', reject); child.on('exit', (code, signal) => resolve({ code, signal }))
    })
    assert.equal(exit.signal, 'SIGKILL')
    const restarted = fresh(t.endpoint)
    assert.deepEqual(await restarted.loadPendingDelivery(kind), envelope)
    assert.equal(downstream, 0)
    // Concrete runtime gap: duplicate delivery returns without consuming inbox.
    const duplicate = kind === 'signal'
      ? await runtime(claimScoped(restarted), workflow).deliverSignal({ runId: kind,
          ...envelope.signalDelivery!, leaseMs: 60_000 })
      : await runtime(claimScoped(restarted), workflow).deliverApproval({ runId: kind,
          approval: envelope.approval!, leaseMs: 60_000 })
    assert.equal(duplicate.kind, 'duplicate')
    assert.deepEqual(await restarted.loadPendingDelivery(kind), envelope)
    // Use the exported core API, not a copied engine/private resume function.
    const scoped = claimScoped(restarted)
    assert.equal((await scoped.claimRun({ runId: kind, leaseOwner: 'restart', leaseMs: 60_000, now: Date.now() })).kind, 'claimed')
    await collect({ workflow, runId: kind, ...await restarted.loadPendingDelivery(kind),
      runStore: createRunStoreAdapter(scoped) })
    await scoped.releaseRunLease({ runId: kind, leaseOwner: 'restart' })
    assert.equal((await restarted.loadRun(kind))?.status, 'finished')
    assert.equal(downstream, 1)
    assert.equal(await restarted.loadPendingDelivery(kind), undefined)
    const resolution = (await restarted.readEvents({ runId: kind })).find(e =>
      e.eventType === (kind === 'signal' ? 'SIGNAL_RESOLVED' : 'APPROVAL_RESOLVED'))!.event
    const { ts, type, stepId, ...actual } = resolution as any
    assert.deepEqual(actual, envelope.signalDelivery
      ? (({ stepId, ...rest }) => rest)(envelope.signalDelivery) : envelope.approval)
    assert.equal(stepId, kind === 'signal' ? 'question' : 'permission')
  }))
}

for (const poison of [false, true]) {
  test(`successful callback then HTTP 503: ${poison ? 'fail-closed boundary' : 'naive wrapper'}`, () => fixture(async t => {
    const base = fresh(t.endpoint)
    let calls = 0
    const workflow = createWorkflow({ id: 'failure' }).handler(async ctx => ctx.step('external', () => {
      calls++
      t.throttlePut()
      return { externalReceipt: 'already-done' }
    }))
    const scoped = claimScoped(base, { poisonOnStorageFailure: poison })
    const result = await runtime(scoped, workflow).startRun({ workflowId: 'failure', runId: 'failure', input: {}, leaseMs: 60_000 })
    assert.equal(result.kind, poison ? 'running' : 'errored')
    if (poison) assert.throws(() => scoped.assertHealthy())
    const run = await base.loadRun('failure')
    assert.equal(calls, 1)
    assert.ok(t.attempts.some(a => a.method === 'PUT' && a.status === 503))
    const events = await base.readEvents({ runId: 'failure' })
    assert.equal(events.some(e => e.eventType === 'STEP_FINISHED'), false)
    assert.equal(run?.status, poison ? 'running' : 'errored')
    assert.equal(events.some(e => e.eventType === 'STEP_FAILED'), false)
    if (poison) {
      // This is NOT proof that the callback can safely be retried. Mark the run
      // unresolved at the caller; never blindly sweep/replay external effects.
      assert.equal(scoped.calls.at(-1), 'appendEvents')
      console.log('BOUNDARY: external effect outcome unresolved; no replay attempted')
    }
  }))
}
