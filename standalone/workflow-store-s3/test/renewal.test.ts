import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { createWorkflow } from '@tanstack/workflow-core'
import { createS3WorkflowStore, claimSingleRun } from '@candidate/workflow-store-s3'
import { localS3 } from './transport.js'

const deferred = () => {
  let resolve!: () => void
  const promise = new Promise<void>(r => { resolve = r })
  return { promise, resolve }
}
async function fixture(id: string) {
  const s3 = await localS3()
  const store = createS3WorkflowStore({ bucket: 'bucket', prefix: 'renew/', conditionalWrites: true,
    client: { endpoint: s3.endpoint, region: 'auto', forcePathStyle: true,
      credentials: { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' } } })
  await store.createRun({ runId: id, workflowId: id, workflowVersion: 'v1', input: {}, now: Date.now() })
  return { s3, store }
}
function measured(s3: Awaited<ReturnType<typeof localS3>>) {
  return { get: s3.attempts.filter(a => a.method === 'GET').length,
    put: s3.attempts.filter(a => a.method === 'PUT').length,
    failures: s3.attempts.filter(a => a.status >= 400 || a.status === 0).length }
}
async function quiet(s3: Awaited<ReturnType<typeof localS3>>) {
  const count = s3.attempts.length
  await sleep(1500)
  assert.equal(s3.attempts.length, count, 'no renewal after exit')
}

test('automatic renewal spans initial lease, rejects competitor, serializes paced checkpoints', { timeout: 40000 }, async () => {
  const { s3, store } = await fixture('long')
  const entered = deferred(); const finish = deferred()
  const worker = await claimSingleRun(store, { runId: 'long', owner: 'a', leaseMs: 8000, autoRenew: { intervalMs: 1200 } })
  const initial = (await store.loadRun('long'))!.lease!.expiresAt
  const workflow = createWorkflow({ id: 'long', version: 'v1' }).handler(ctx => ctx.step('long', () => worker.protect(async signal => {
    assert.equal(signal, worker.signal)
    entered.resolve()
    await finish.promise
    return 42
  })))
  const drive = worker.drive(workflow)
  try {
    await entered.promise
    await sleep(Math.max(1, initial - Date.now() + 300))
    assert.equal(worker.signal.aborted, false)
    assert.ok((await store.loadRun('long'))!.lease!.expiresAt > initial)
    await assert.rejects(claimSingleRun(store, { runId: 'long', owner: 'b', leaseMs: 8000 }), /not-claimable/)
    // Hold the next mutation at the HTTP boundary. Finishing the callback queues
    // checkpoints while heartbeat/checkpoint pacing is still in flight.
    const gate = s3.holdPut()
    await gate.reached // callback still blocked: this can only be a heartbeat
    finish.resolve()
    const puts = s3.attempts.filter(a => a.method === 'PUT').length
    await sleep(1500)
    assert.equal(s3.attempts.filter(a => a.method === 'PUT').length, puts, 'no concurrent own PUT')
    gate.release()
    assert.equal((await drive)?.output, 42)
    assert.equal((await store.loadRun('long'))?.lease, undefined)
    assert.equal(worker.signal.aborted, true)
    assert.equal(s3.attempts.filter(a => a.status === 412).length, 0)
    const writes = s3.attempts.filter(a => a.method === 'PUT')
    for (let i = 1; i < writes.length; i++) assert.ok(writes[i]!.at - writes[i - 1]!.at >= 1000)
    await quiet(s3)
    console.log('auto long + overlap measured', measured(s3))
  } finally { finish.resolve(); await drive.catch(() => {}); await worker.release(); store.close(); await s3.close() }
})

test('checkpoint-first overlap queues heartbeat behind full paced mutation', { timeout: 20000 }, async () => {
  const { s3, store } = await fixture('checkpoint')
  const worker = await claimSingleRun(store, { runId: 'checkpoint', owner: 'a', leaseMs: 30000, autoRenew: { intervalMs: 10000 } })
  let gate: ReturnType<typeof s3.holdPut> | undefined
  const ready = deferred()
  const workflow = createWorkflow({ id: 'checkpoint', version: 'v1' }).handler(ctx => ctx.step('call', () => worker.protect(async () => {
    gate = s3.holdPut(); ready.resolve(); return 42
  })))
  const drive = worker.drive(workflow)
  try {
    await ready.promise; await gate!.reached
    const heartbeat = worker.heartbeat()
    const count = s3.attempts.length
    await sleep(1300)
    assert.equal(s3.attempts.length, count, 'heartbeat does not even read a stale checkpoint snapshot')
    gate!.release()
    await heartbeat
    assert.equal((await drive)?.output, 42)
    assert.equal(s3.attempts.filter(a => a.status === 412).length, 0)
    await quiet(s3)
    console.log('checkpoint-first overlap measured', measured(s3))
  } finally { gate?.release(); await drive.catch(() => {}); await worker.release(); store.close(); await s3.close() }
})

test('failed automatic heartbeat aborts cooperative callback and denies hostile continuation', { timeout: 30000 }, async () => {
  const { s3, store } = await fixture('failure')
  const worker = await claimSingleRun(store, { runId: 'failure', owner: 'a', leaseMs: 10000, autoRenew: { intervalMs: 1200 } })
  let effects = 0; let denied = 0
  const workflow = createWorkflow({ id: 'failure', version: 'v1' }).handler(ctx => ctx.step('call', () => worker.protect(async signal => {
    effects++ // already-issued external work cannot be undone
    s3.throttlePut()
    await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }))
    try { await worker.protect(async () => { effects++; return 0 }) } catch { denied++ }
    return 1
  })))
  try {
    await assert.rejects(worker.drive(workflow))
    assert.equal(effects, 1); assert.equal(denied, 1)
    assert.equal(worker.signal.aborted, true)
    assert.throws(worker.assertHealthy)
    await assert.rejects(worker.heartbeat())
    assert.equal((await store.loadRun('failure'))?.status, 'running')
    assert.equal((await store.loadRun('failure'))?.lease, undefined)
    await quiet(s3)
    console.log('auto failed renewal measured', measured(s3))
  } finally { await worker.release(); store.close(); await s3.close() }
})

test('expiry aborts even with stalled renewal; takeover survives stale write and release', { timeout: 30000 }, async () => {
  const { s3, store } = await fixture('stale')
  const worker = await claimSingleRun(store, { runId: 'stale', owner: 'a', leaseMs: 6000, autoRenew: { intervalMs: 1200 } })
  const entered = deferred(); const done = deferred()
  let gate: ReturnType<typeof s3.holdPut> | undefined
  const workflow = createWorkflow({ id: 'stale', version: 'v1' }).handler(ctx => ctx.step('call', () => worker.protect(async signal => {
    gate = s3.holdPut()
    entered.resolve()
    await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }))
    done.resolve()
    return 1
  })))
  const drive = worker.drive(workflow)
  // Attach immediately: drive must fail, but only after pending renewal drains.
  const outcome = drive.then(() => false, () => true)
  try {
    await entered.promise
    await gate!.reached
    await done.promise
    assert.equal(worker.signal.aborted, true)
    const next = await store.claimRun({ runId: 'stale', leaseOwner: 'b', leaseMs: 20000, now: Date.now() })
    assert.equal(next.kind, 'claimed')
    await assert.rejects(worker.protect(async () => 1))
    gate!.release()
    assert.equal(await outcome, true)
    assert.equal((await store.loadRun('stale'))?.lease?.owner, 'b')
    assert.equal(s3.attempts.filter(a => a.status === 412).length, 1)
    await quiet(s3)
    console.log('auto stale takeover measured', measured(s3))
  } finally { gate?.release(); await outcome; await worker.release(); store.close(); await s3.close() }
})

test('release drains in-flight renewal, is idempotent, and closes unused and mismatched workers', { timeout: 30000 }, async () => {
  const { s3, store } = await fixture('release')
  const worker = await claimSingleRun(store, { runId: 'release', owner: 'a', leaseMs: 15000, autoRenew: { intervalMs: 1200 } })
  let gate: ReturnType<typeof s3.holdPut> | undefined
  const entered = deferred(); const finish = deferred()
  const workflow = createWorkflow({ id: 'release', version: 'v1' }).handler(ctx => ctx.step('call', () => worker.protect(async () => {
    gate = s3.holdPut(); entered.resolve(); await finish.promise; return 1
  })))
  const outcome = worker.drive(workflow).then(() => false, () => true)
  try {
    await entered.promise; await gate!.reached
    let released = false
    const release = worker.release().then(() => { released = true })
    assert.equal(worker.signal.aborted, true)
    await sleep(1400)
    assert.equal(released, false)
    gate!.release()
    await release
    finish.resolve()
    assert.equal(await outcome, true)
    await worker.release()
    assert.equal((await store.loadRun('release'))?.lease, undefined)
    await quiet(s3)
    const unused = await claimSingleRun(store, { runId: 'release', owner: 'unused', leaseMs: 15000, autoRenew: { intervalMs: 1200 } })
    await unused.release(); await quiet(s3)
    await assert.rejects(unused.protect(async () => 1), /closed/)
    const mismatch = await claimSingleRun(store, { runId: 'release', owner: 'wrong', leaseMs: 15000, autoRenew: { intervalMs: 1200 } })
    await assert.rejects(mismatch.drive(createWorkflow({ id: 'wrong', version: 'v1' }).handler(async () => 1)), /identity/)
    assert.equal(mismatch.signal.aborted, true)
    await quiet(s3)
    console.log('auto release + mismatch measured', measured(s3))
  } finally { gate?.release(); finish.resolve(); await outcome; await worker.release(); store.close(); await s3.close() }
})

for (const teardown of ['explicit', 'drive'] as const) {
  test(`synchronous abort-listener release shares cleanup during ${teardown} teardown`, { timeout: 20000 }, async () => {
    const id = `reentrant-${teardown}`
    const { s3, store } = await fixture(id)
    let releases = 0
    const releaseRunLease = store.releaseRunLease.bind(store)
    store.releaseRunLease = args => { releases++; return releaseRunLease(args) }
    const worker = await claimSingleRun(store, { runId: id, owner: 'a', leaseMs: 15000, autoRenew: { intervalMs: 1200 } })
    let nested: Promise<void> | undefined
    let listenerClosed = false
    worker.signal.addEventListener('abort', () => {
      try { worker.assertHealthy() } catch { listenerClosed = true }
      nested = worker.release()
      // Observe rejection immediately, including on the unfixed implementation.
      void nested.catch(() => {})
    }, { once: true })
    try {
      if (teardown === 'explicit') {
        const outer = worker.release()
        const results = await Promise.allSettled([outer, nested!])
        assert.equal(nested, outer, 'abort listener receives the already-cached release promise')
        assert.deepEqual(results.map(result => result.status), ['fulfilled', 'fulfilled'])
      } else {
        const workflow = createWorkflow({ id, version: 'v1' }).handler(async () => 42)
        assert.equal((await worker.drive(workflow))?.output, 42, 'normal drive teardown succeeds')
      }
      assert.ok(nested, 'abort listener ran synchronously during release')
      assert.equal(worker.release(), nested, 'later callers receive the same promise')
      await nested
      assert.equal(listenerClosed, true, 'closed before abort dispatch')
      assert.equal(releases, 1, 'one storage release')
      assert.equal((await store.loadRun(id))?.lease, undefined)
      assert.equal(s3.attempts.filter(a => a.status === 412).length, 0, 'no competing conditional release')
      await quiet(s3)
    } finally { await worker.release().catch(() => {}); store.close(); await s3.close() }
  })
}

test('manual mode has no automatic renewals; ownership loss latches and aborts', { timeout: 20000 }, async () => {
  const { s3, store } = await fixture('manual')
  try {
    const count = s3.attempts.length
    await assert.rejects(claimSingleRun(store, { runId: 'manual', owner: 'bad', leaseMs: 5000, autoRenew: { intervalMs: 5000 } }), /interval/)
    assert.equal(s3.attempts.length, count, 'invalid option fails before claim')
    const worker = await claimSingleRun(store, { runId: 'manual', owner: 'a', leaseMs: 8000 })
    await quiet(s3)
    await worker.heartbeat()
    await store.releaseRunLease({ runId: 'manual', leaseOwner: 'a', leaseGeneration: (await store.loadRun('manual'))!.lease!.generation })
    await assert.rejects(worker.protect(async () => 1), /ownership lost/)
    assert.equal(worker.signal.aborted, true)
    assert.throws(worker.assertHealthy, /ownership lost/)
    await assert.rejects(worker.protect(async () => 1), /ownership lost/)
    await worker.release(); await quiet(s3)
    console.log('manual ownership measured', measured(s3))
  } finally { store.close(); await s3.close() }
})
