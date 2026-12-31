import assert from 'node:assert/strict'
import { test } from 'node:test'
import { spawn } from 'node:child_process'
import { createServer } from 'node:http'
import { mkdtempSync, readFileSync, openSync, writeFileSync, fsyncSync, closeSync, rmSync, existsSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { localS3 } from './transport.ts'

function record(value: unknown): Record<string, unknown> {
  assert.ok(value && typeof value === 'object')
  return Object.fromEntries(Object.entries(value))
}
async function worker(endpoint: string, remote: string, mode: string, target = '', signalId = '') {
  const child = spawn(process.execPath, ['--import', 'tsx', 'paused-child.ts', endpoint, remote, mode, target, signalId],
    { stdio: ['ignore', 'inherit', 'inherit', 'ipc'] })
  let report: unknown
  child.on('message', message => { report = message })
  const signal = await new Promise<string | null>((resolve, reject) => {
    child.on('error', reject)
    child.on('exit', (code, signal) => code === null ? resolve(signal) : reject(new Error(`Worker exited ${code}`)))
  })
  assert.equal(signal, 'SIGKILL')
  return report === undefined ? undefined : record(report)
}

// Receipt and effect share an fsynced receiver record, independent of S3 and
// workers. Mode changes only visibility/validity of lookup, never effect state.
async function receiver(directory: string, applied: () => void) {
  let visibility: 'missing' | 'wrong' | 'invalid' | 'failed' | 'positive' = 'missing'
  const requests: string[] = []
  const server = createServer((req, res) => {
    const key = decodeURIComponent(req.url!.slice(1))
    const path = join(directory, Buffer.from(key).toString('hex'))
    requests.push(`${req.method} ${key}`)
    if (req.method === 'PUT' && !existsSync(path)) {
      const fd = openSync(path, 'wx')
      try { writeFileSync(fd, JSON.stringify({ key, applied: 1 })); fsyncSync(fd) } finally { closeSync(fd) }
      const dir = openSync(directory, 'r')
      try { fsyncSync(dir) } finally { closeSync(dir) }
      applied()
    }
    if (req.method === 'GET') {
      if (visibility === 'failed') { res.writeHead(503); res.end(); return }
      if (visibility === 'missing' || !existsSync(path)) { res.writeHead(404); res.end(); return }
      if (visibility === 'wrong' || visibility === 'invalid') {
        res.setHeader('content-type', 'application/json')
        res.end(JSON.stringify({ key: visibility === 'wrong' ? 'wrong-key' : key, applied: visibility === 'wrong' ? 1 : 0 }))
        return
      }
    }
    res.setHeader('content-type', 'application/json')
    res.end(readFileSync(path))
  })
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
  const address = server.address()
  assert.ok(address && typeof address === 'object')
  return { requests, endpoint: `http://127.0.0.1:${address.port}`,
    set: (next: typeof visibility) => { visibility = next },
    close: () => new Promise<void>((resolve, reject) => server.close(e => e ? reject(e) : resolve())) }
}

test('official public RunStore: unknown stays natively paused; late receipt completes original run once', { timeout: 60_000 }, async () => {
  const t = await localS3()
  const directory = mkdtempSync(join(tmpdir(), 'compat-paused-receiver-'))
  let effects = 0
  let remote = await receiver(directory, () => { effects++; t.throttlePut() })
  const counts = (from: number) => {
    const attempts = t.attempts.slice(from)
    return { GET: attempts.filter(a => a.method === 'GET').length,
      PUT: attempts.filter(a => a.method === 'PUT').length,
      failed: attempts.filter(a => a.status >= 400).length }
  }
  const measurements: Record<string, unknown> = {}
  const receiverRequests: string[] = []
  async function restartReceiver() {
    receiverRequests.push(...remote.requests)
    await remote.close()
    remote = await receiver(directory, () => { effects++ })
  }
  try {
    const first = await worker(t.endpoint, remote.endpoint, 'first')
    assert.equal(first, undefined, 'actual process death during failed checkpoint, before any handler continuation')
    measurements.interrupted = counts(0)
    assert.equal(effects, 1)
    assert.equal(remote.requests.filter(r => r.startsWith('PUT')).length, 1)
    const snapshot = () => {
      const stored = t.objects.get('native/original-run')
      assert.ok(stored)
      const raw: unknown = JSON.parse(stored.body)
      const v = record(raw)
      assert.ok(Array.isArray(v.events))
      return { state: record(v.state), events: v.events.map(record) }
    }
    const initial = snapshot()
    assert.equal(initial.state.status, 'running')
    assert.equal(initial.events.length, 0, 'no original action checkpoint exists')
    assert.equal(t.attempts.filter(a => a.status === 503).length, 1)
    const intent = [...t.objects.entries()].filter(([key]) => key.startsWith('paused-intents/'))
    assert.equal(intent.length, 1)
    const immutableIntent = intent[0]
    await restartReceiver()
    let before = t.attempts.length
    let report = await worker(t.endpoint, remote.endpoint, 'recover')
    measurements.recoverMissing = counts(before)
    assert.equal(report?.blocked, 1)
    let current = snapshot()
    function paused(round: number) {
      const v = snapshot()
      assert.equal(v.state.status, 'paused')
      assert.equal(record(v.state.waitingFor).stepId, `receipt-wake-${round}`)
      assert.equal(v.events.some(e => e.type === 'RUN_ERRORED' || e.type === 'STEP_FAILED'), false)
      assert.equal(v.events.some(e => e.stepId === 'subsequent-authorized'), false)
      assert.equal(v.state.runId, 'original-run')
      assert.equal(v.state.workflowId, 'paused-action')
      assert.equal(v.state.workflowVersion, 'v1')
      assert.deepEqual(v.state.input, { original: true })
      assert.equal(v.state.createdAt, initial.state.createdAt)
      assert.deepEqual(t.objects.get(immutableIntent![0]), immutableIntent![1])
      assert.equal([...t.objects.keys()].filter(k => k.startsWith('paused-intents/')).length, 1)
      return v
    }
    current = paused(0)
    assert.deepEqual(current.events.filter(e => e.type === 'STEP_FINISHED').map(e => record(e.result).status), ['unresolved', 'unresolved'])
    // No signal: a fresh recovery must stay at the exact same native wait.
    before = t.attempts.length
    await worker(t.endpoint, remote.endpoint, 'recover')
    measurements.noSignal = counts(before)
    current = paused(0)
    const preserved = current.events
    // Wrong native target is rejected without a persisted resolution.
    await worker(t.endpoint, remote.endpoint, 'wake', 'wrong-target', 'wrong')
    assert.deepEqual(snapshot().events, preserved)
    paused(0)
    for (const [round, visibility] of ['missing', 'wrong', 'invalid', 'failed'].entries()) {
      assert.ok(visibility === 'missing' || visibility === 'wrong' || visibility === 'invalid' || visibility === 'failed')
      remote.set(visibility)
      before = t.attempts.length
      report = await worker(t.endpoint, remote.endpoint, 'wake', `receipt-wake-${round}`, `hint-${round}`)
      measurements[visibility] = counts(before)
      assert.ok(Number(report?.blocked) >= 1)
      current = paused(round + 1)
      const history = current.events
      // Duplicate delivery for the old target must not advance the new wait.
      await worker(t.endpoint, remote.endpoint, 'wake', `receipt-wake-${round}`, `hint-${round}`)
      assert.deepEqual(snapshot().events, history)
      paused(round + 1)
    }
    assert.equal(effects, 1)
    assert.equal(remote.requests.filter(r => r.startsWith('PUT')).length, 0)
    // A new receiver service instance exposes the durable late receipt.
    await restartReceiver()
    remote.set('positive')
    const prefix = snapshot().events
    before = t.attempts.length
    report = await worker(t.endpoint, remote.endpoint, 'wake', 'receipt-wake-4', 'late-authoritative')
    measurements.late = counts(before)
    current = snapshot()
    assert.equal(current.state.status, 'finished')
    assert.equal(current.state.runId, initial.state.runId)
    assert.equal(current.state.workflowVersion, initial.state.workflowVersion)
    assert.equal(current.state.createdAt, initial.state.createdAt)
    assert.deepEqual(current.state.input, initial.state.input)
    assert.deepEqual(current.events.slice(0, prefix.length), prefix, 'append-only original history')
    assert.equal(current.events.filter(e => e.type === 'RUN_FINISHED').length, 1)
    assert.equal(current.events.filter(e => e.type === 'STEP_FINISHED' && e.stepId === 'external-effect').length, 1)
    assert.equal(current.events.filter(e => e.type === 'STEP_FINISHED' && e.stepId === 'subsequent-authorized').length, 1)
    assert.equal(record(current.state.output).applied, 1)
    assert.equal(record(current.state.output).key, immutableIntent![1].body)
    assert.equal(effects, 1)
    assert.equal(remote.requests.filter(r => r.startsWith('GET')).length, 1, 'wake revalidates authoritative lookup')
    assert.equal(remote.requests.filter(r => r.startsWith('PUT')).length, 0)
    const final = current
    await worker(t.endpoint, remote.endpoint, 'wake', 'receipt-wake-4', 'late-authoritative')
    await worker(t.endpoint, remote.endpoint, 'recover')
    assert.deepEqual(snapshot(), final, 'duplicates and terminal recovery cannot reapply or rewrite')
    assert.equal(effects, 1)
    assert.deepEqual(t.objects.get(immutableIntent![0]), immutableIntent![1])
    receiverRequests.push(...remote.requests)
    assert.equal(receiverRequests.filter(r => r.startsWith('PUT')).length, 1)
    assert.equal(receiverRequests.filter(r => r.startsWith('GET')).length, 7)
    console.log('PAUSED STORAGE', JSON.stringify({ phases: measurements, total: counts(0), receiver: receiverRequests, effects }))
  } finally { await remote.close(); await t.close(); rmSync(directory, { recursive: true, force: true }) }
})
