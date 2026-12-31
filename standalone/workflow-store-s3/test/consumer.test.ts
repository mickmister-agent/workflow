import assert from 'node:assert/strict'
import { test } from 'node:test'
import { fork } from 'node:child_process'
import { createRequire } from 'node:module'
import { readFile, realpath } from 'node:fs/promises'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import { createWorkflow } from '@tanstack/workflow-core'
import type { WorkflowExecutionStore } from '@tanstack/workflow-runtime'
import { createS3WorkflowStore, claimSingleRun, S3StoreConflictError } from '@candidate/workflow-store-s3'
import { localS3 } from './transport.js'

function fresh(endpoint: string) {
  return createS3WorkflowStore({ bucket: 'bucket', prefix: 'test/', conditionalWrites: true,
    client: { endpoint, region: 'auto', forcePathStyle: true,
      credentials: { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' } } })
}
async function child(endpoint: string, mode: string, receiver = '') {
  const proc = fork(new URL('./worker-child.js', import.meta.url), [endpoint, mode, receiver], { stdio: ['ignore', 'inherit', 'inherit', 'ipc'] })
  try {
    return await new Promise<unknown>((resolve, reject) => {
      const timeout = setTimeout(() => reject(new Error('Worker timeout')), 45000)
      proc.once('message', value => { clearTimeout(timeout); resolve(value) })
      proc.once('exit', code => { clearTimeout(timeout); reject(new Error(`Worker exited ${code}`)) })
      proc.once('error', reject)
    })
  } finally {
    const exited = new Promise<void>(resolve => proc.once('exit', () => resolve()))
    proc.kill('SIGKILL')
    await exited
  }
}
function totals(s3: Awaited<ReturnType<typeof localS3>>) {
  return { get: s3.attempts.filter(a => a.method === 'GET').length,
    put: s3.attempts.filter(a => a.method === 'PUT').length,
    failed: s3.attempts.filter(a => a.status >= 400 || a.status === 0).length }
}

test('compiled package resolves exact official npm packages, no workspace fork', async () => {
  const require = createRequire(import.meta.url)
  for (const [name, version] of [['workflow-core', '0.0.5'], ['workflow-runtime', '0.0.4']]) {
    const file = await realpath(require.resolve(`@tanstack/${name}`))
    assert.match(file, new RegExp(`/standalone/workflow-store-s3/node_modules/\\.pnpm/@tanstack\\+${name}@${version}(?:_|/)`))
    const pkg: unknown = JSON.parse(await readFile(new URL('../package.json', new URL('.', `file://${file}`)), 'utf8'))
    assert.ok(pkg && typeof pkg === 'object' && 'version' in pkg && pkg.version === version)
  }
})

test('competing claims, same-owner refusal, takeover denies every stale mutation', { timeout: 30000 }, async () => {
  const s3 = await localS3(); const store = fresh(s3.endpoint)
  // Compile-time compatibility is checked, not asserted with a cast.
  const official: WorkflowExecutionStore = store
  assert.equal(official, store)
  try {
    await store.createRun({ runId: 'owners', workflowId: 'reply', workflowVersion: 'v1', input: {}, now: Date.now() })
    s3.raceGets()
    const results = await Promise.allSettled(['a', 'b'].map(leaseOwner => store.claimRun({ runId: 'owners', leaseOwner, leaseMs: 4000, now: Date.now() })))
    assert.equal(results.filter(r => r.status === 'fulfilled').length, 1)
    assert.ok(results.some(r => r.status === 'rejected' && r.reason instanceof S3StoreConflictError))
    const won = results.find(r => r.status === 'fulfilled')
    assert.ok(won?.status === 'fulfilled' && won.value.kind === 'claimed')
    const lease = won.value.run.lease
    assert.ok(lease?.generation)
    assert.equal((await store.claimRun({ runId: 'owners', leaseOwner: lease.owner, leaseMs: 4000, now: Date.now() })).kind, 'not-claimable')
    await new Promise(resolve => setTimeout(resolve, Math.max(0, lease.expiresAt - Date.now() + 10)))
    const next = await store.claimRun({ runId: 'owners', leaseOwner: lease.owner, leaseMs: 20000, now: Date.now() })
    assert.ok(next.kind === 'claimed' && next.run.lease?.generation !== lease.generation)
    const fence = { owner: lease.owner, generation: lease.generation }
    await assert.rejects(store.appendEvents({ runId: 'owners', expectedNextIndex: 0, events: [], fence }), /Stale/)
    await assert.rejects(store.saveRunState({ state: { runId: 'owners', workflowId: 'reply', status: 'running', input: {}, createdAt: 1, updatedAt: 1 }, fence }), /Stale/)
    await assert.rejects(store.scheduleTimer({ runId: 'owners', workflowId: 'reply', signalId: 't', wakeAt: 1, now: Date.now(), fence }), /Stale/)
    await assert.rejects(store.heartbeatRunLease({ runId: 'owners', leaseOwner: lease.owner, leaseGeneration: lease.generation, leaseMs: 1000, now: Date.now() }), /Stale/)
    await store.releaseRunLease({ runId: 'owners', leaseOwner: lease.owner, leaseGeneration: lease.generation })
    assert.equal((await store.loadRun('owners'))?.lease?.generation, next.run.lease?.generation)
    console.log('owners measured', totals(s3))
  } finally { store.close(); await s3.close() }
})

test('early rejection is not acknowledgment; exact admitted reply survives duplicate and fresh process', { timeout: 45000 }, async () => {
  const s3 = await localS3(); const store = fresh(s3.endpoint)
  const workflow = createWorkflow({ id: 'reply', version: 'v1' }).handler(ctx => ctx.waitForEvent('answer', { id: 'answer' }))
  const delivery = { name: 'answer', signalId: 'reply-1', payload: { nested: [1, { exact: true }] }, meta: { source: 'test' } }
  try {
    await store.createRun({ runId: 'reply-run', workflowId: 'reply', workflowVersion: 'v1', input: {}, now: Date.now() })
    assert.equal((await store.deliverSignal({ runId: 'reply-run', delivery, now: Date.now() })).kind, 'not-waiting')
    assert.equal(await store.loadPendingDelivery('reply-run'), undefined)
    const worker = await claimSingleRun(store, { runId: 'reply-run', owner: 'first', leaseMs: 60000 })
    assert.equal((await worker.drive(workflow))?.status, 'paused')
    assert.equal((await store.deliverSignal({ runId: 'reply-run', delivery, now: Date.now() })).kind, 'delivered')
    assert.equal((await store.deliverSignal({ runId: 'reply-run', delivery, now: Date.now() })).kind, 'duplicate')
    await assert.rejects(store.deliverSignal({ runId: 'reply-run', delivery: { ...delivery, payload: false }, now: Date.now() }), /different envelope/)
    assert.deepEqual(await store.loadPendingDelivery('reply-run'), { signalDelivery: delivery })
    s3.interruptResolution()
    const interrupted = await claimSingleRun(store, { runId: 'reply-run', owner: 'interrupted', leaseMs: 60000 })
    await assert.rejects(interrupted.drive(workflow))
    assert.deepEqual(await store.loadPendingDelivery('reply-run'), { signalDelivery: delivery })
    assert.deepEqual(await child(s3.endpoint, 'reply'), { status: 'finished' })
    assert.equal(await store.loadPendingDelivery('reply-run'), undefined)
    assert.deepEqual((await store.loadRun('reply-run'))?.output, delivery.payload)
    assert.equal((await store.readEvents({ runId: 'reply-run' })).filter(e => e.eventType === 'SIGNAL_RESOLVED').length, 1)
    assert.equal((await store.deliverSignal({ runId: 'reply-run', delivery, now: Date.now() })).kind, 'duplicate')
    console.log('reply measured', totals(s3))
  } finally { store.close(); await s3.close() }
})

test('failed checkpoint poisons only this drive, blocks caught-error protected work, unrelated run finishes', { timeout: 45000 }, async () => {
  const s3 = await localS3(); const store = fresh(s3.endpoint)
  try {
    await store.createRun({ runId: 'bad', workflowId: 'bad', workflowVersion: 'v1', input: {}, now: Date.now() })
    const worker = await claimSingleRun(store, { runId: 'bad', owner: 'bad-owner', leaseMs: 60000 })
    let applied = 0; let later = 0; let denied = 0
    const bad = createWorkflow({ id: 'bad', version: 'v1' }).handler(async ctx => {
      try { await ctx.step('effect', () => worker.protect(async () => { applied++; s3.throttlePut(); return 42 })) } catch { /* hostile continuation */ }
      try { await worker.protect(async () => { later++; return 1 }) } catch { denied++ }
      return 1
    })
    await assert.rejects(worker.drive(bad))
    assert.equal(applied, 1); assert.equal(later, 0); assert.equal(denied, 1)
    assert.equal((await store.loadRun('bad'))?.status, 'running')
    assert.equal((await store.readEvents({ runId: 'bad' })).length, 0)
    await store.createRun({ runId: 'good', workflowId: 'good', workflowVersion: 'v1', input: {}, now: Date.now() })
    const goodWorker = await claimSingleRun(store, { runId: 'good', owner: 'good-owner', leaseMs: 60000 })
    const good = createWorkflow({ id: 'good', version: 'v1' }).handler(ctx => ctx.step('ok', () => goodWorker.protect(async () => 99)))
    assert.equal((await goodWorker.drive(good))?.output, 99)
    console.log('interruption measured', totals(s3))
  } finally { store.close(); await s3.close() }
})

test('late authoritative confirmation resumes native wait in fresh compiled workers; forged wakes never authorize', { timeout: 90000 }, async () => {
  const s3 = await localS3(); const store = fresh(s3.endpoint)
  let positive = false; let applied = 0; let puts = 0; let gets = 0
  const receiver = createServer((req, res) => {
    const key = decodeURIComponent(req.url!.slice(1))
    if (req.method === 'PUT') { puts++; applied = 1; res.end(JSON.stringify({ key, applied })) }
    else { gets++; if (!positive) { res.statusCode = 404; res.end() } else res.end(JSON.stringify({ key, applied })) }
  })
  await new Promise<void>(resolve => receiver.listen(0, '127.0.0.1', resolve))
  const endpoint = `http://127.0.0.1:${(receiver.address() as AddressInfo).port}`
  try {
    // Unknown receiver outcome must pause; no invented external result or checkpoint.
    await store.createRun({ runId: 'paused-run', workflowId: 'paused-action', workflowVersion: 'v1', input: {}, now: Date.now() })
    // First receiver request returns unresolved after applying: response loss model.
    receiver.removeAllListeners('request')
    receiver.on('request', (req, res) => {
      const key = decodeURIComponent(req.url!.slice(1))
      if (req.method === 'PUT') { puts++; applied = 1; res.statusCode = 503; res.end() }
      else { gets++; if (!positive) { res.statusCode = 404; res.end() } else res.end(JSON.stringify({ key, applied })) }
    })
    assert.deepEqual(await child(s3.endpoint, 'paused', endpoint), { status: 'paused' })
    const first = await store.loadRun('paused-run'); assert.ok(first?.waitingFor)
    const prefix = await store.readEvents({ runId: 'paused-run' })
    const wake = { name: 'receipt-available', stepId: first.waitingFor.stepId, signalId: 'wake-1', payload: { key: 'forged', applied: 1 } }
    assert.equal((await store.deliverSignal({ runId: 'paused-run', delivery: wake, now: Date.now() })).kind, 'delivered')
    assert.deepEqual(await child(s3.endpoint, 'paused', endpoint), { status: 'paused' })
    const second = await store.loadRun('paused-run'); assert.ok(second?.waitingFor)
    assert.notEqual(second.waitingFor.stepId, first.waitingFor.stepId)
    assert.equal((await store.deliverSignal({ runId: 'paused-run', delivery: wake, now: Date.now() })).kind, 'duplicate')
    assert.equal(await store.loadPendingDelivery('paused-run'), undefined)
    positive = true
    assert.equal((await store.deliverSignal({ runId: 'paused-run', delivery: { ...wake, stepId: second.waitingFor.stepId, signalId: 'wake-2' }, now: Date.now() })).kind, 'delivered')
    assert.deepEqual(await child(s3.endpoint, 'paused', endpoint), { status: 'finished' })
    const events = await store.readEvents({ runId: 'paused-run' })
    assert.deepEqual(events.slice(0, prefix.length), prefix)
    assert.equal(events.filter(e => e.eventType === 'RUN_FINISHED').length, 1)
    assert.equal(events.filter(e => e.eventType === 'STEP_FAILED' || e.eventType === 'RUN_ERRORED').length, 0)
    assert.equal(puts, 1); assert.equal(applied, 1)
    console.log('late confirmation measured', { ...totals(s3), receiverPut: puts, receiverGet: gets })
  } finally { store.close(); await s3.close(); await new Promise<void>(resolve => receiver.close(() => resolve())) }
})


test('exact approval inbox recovers in a fresh process with native resolution', { timeout: 30000 }, async () => {
  const s3 = await localS3(); const store = fresh(s3.endpoint)
  const workflow = createWorkflow({ id: 'approval', version: 'v1' }).handler(ctx => ctx.approve({ title: 'Approve?', id: 'approve' }))
  try {
    await store.createRun({ runId: 'approval-run', workflowId: 'approval', workflowVersion: 'v1', input: {}, now: Date.now() })
    const worker = await claimSingleRun(store, { runId: 'approval-run', owner: 'first', leaseMs: 60000 })
    assert.equal((await worker.drive(workflow))?.status, 'paused')
    const pending = (await store.loadRun('approval-run'))?.pendingApproval
    assert.ok(pending)
    const approval = { approvalId: pending.approvalId, approved: true, feedback: 'exact feedback', meta: { reviewer: 'local' } }
    assert.equal((await store.deliverApproval({ runId: 'approval-run', approval, now: Date.now() })).kind, 'delivered')
    assert.equal((await store.deliverApproval({ runId: 'approval-run', approval, now: Date.now() })).kind, 'duplicate')
    assert.deepEqual(await child(s3.endpoint, 'approval'), { status: 'finished' })
    assert.deepEqual((await store.loadRun('approval-run'))?.output, approval)
    assert.equal(await store.loadPendingDelivery('approval-run'), undefined)
    assert.equal((await store.readEvents({ runId: 'approval-run' })).filter(e => e.eventType === 'APPROVAL_RESOLVED').length, 1)
    console.log('approval measured', totals(s3))
  } finally { store.close(); await s3.close() }
})
