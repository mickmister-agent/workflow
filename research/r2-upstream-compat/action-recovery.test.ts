import assert from 'node:assert/strict'
import { test } from 'node:test'
import { spawn } from 'node:child_process'
import { createServer } from 'node:http'
import { mkdtempSync, readFileSync, openSync, writeFileSync, fsyncSync, closeSync, rmSync, existsSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import type { AddressInfo } from 'node:net'
import { localS3 } from './transport.ts'

// A different service/storage namespace, not a worker variable or a workflow
// checkpoint. Persist and fsync receipt+effect together before replying. This
// receiver's single serial synchronous publication is an APPLICATION guarantee.
async function receiver(directory: string, lookup: boolean, applied: () => void) {
  const requests: string[] = []
  const server = createServer((req, res) => {
    const key = decodeURIComponent(req.url!.slice(1))
    const path = join(directory, Buffer.from(key).toString('hex'))
    requests.push(`${req.method} ${key}`)
    if (req.method === 'GET' && (!lookup || !existsSync(path))) { res.writeHead(404); res.end(); return }
    if (req.method === 'PUT' && !existsSync(path)) {
      const fd = openSync(path, 'wx')
      try { writeFileSync(fd, JSON.stringify({ key, applied: 1 })); fsyncSync(fd) } finally { closeSync(fd) }
      const dir = openSync(directory, 'r')
      try { fsyncSync(dir) } finally { closeSync(dir) }
      applied()
    }
    res.setHeader('content-type', 'application/json')
    res.end(readFileSync(path))
  })
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
  return { requests, endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    close: () => new Promise<void>((resolve, reject) => server.close(e => e ? reject(e) : resolve())) }
}
async function worker(endpoint: string, remote: string, mode: string) {
  const child = spawn(process.execPath, ['--import', 'tsx', 'action-child.ts', endpoint, remote, mode],
    { stdio: ['ignore', 'inherit', 'inherit', 'ipc'] })
  let report: unknown
  child.on('message', message => { report = message })
  const signal = await new Promise<string | null>((resolve, reject) => {
    child.on('error', reject)
    child.on('exit', (code, signal) => code === null ? resolve(signal) : reject(new Error(`Worker exited ${code}`)))
  })
  assert.equal(signal, 'SIGKILL')
  assert.ok(report)
  return report
}
for (const lookup of [true, false]) {
  test(`external effect/checkpoint 503/SIGKILL: ${lookup ? 'lookup recovers' : 'unknown blocks fresh workers'}`, async () => {
    const t = await localS3()
    const directory = mkdtempSync(join(tmpdir(), 'compat-receiver-'))
    let effects = 0
    let remote = await receiver(directory, lookup, () => { effects++; t.throttlePut() })
    try {
      const first = await worker(t.endpoint, remote.endpoint, 'first')
      assert.deepEqual(first, { result: 'running', status: 'running', blockedSubsequent: true, finished: 0 })
      assert.equal(effects, 1)
      assert.equal(remote.requests.filter(r => r.startsWith('PUT')).length, 1)
      assert.ok(t.attempts.some(a => a.method === 'PUT' && a.status === 503))
      assert.equal([...t.objects.keys()].filter(k => k.startsWith('intents/')).length, 1,
        'swallowed storage error must not authorize even a subsequent intent')
      // Restart the receiver too: receipt identity is on disk, not in its heap.
      await remote.close()
      remote = await receiver(directory, lookup, () => { effects++ })
      const before = t.attempts.length
      const second = await worker(t.endpoint, remote.endpoint, 'restart')
      if (lookup) {
        assert.deepEqual(second, { status: 'finished', blockedSubsequent: false, finished: 1 })
      } else {
        // Without receipt the engine calls this an application error. The
        // durable intent still prohibits resend in a third fresh worker.
        assert.deepEqual(second, { status: 'errored', blockedSubsequent: false, finished: 0 })
        const third = await worker(t.endpoint, remote.endpoint, 'audit')
        assert.deepEqual(third, second)
      }
      assert.equal(effects, 1)
      assert.equal(remote.requests.filter(r => r.startsWith('PUT')).length, 0)
      assert.ok(remote.requests.some(r => r.includes('external-effect')))
      const counts = (attempts: typeof t.attempts) => ({
        GET: attempts.filter(a => a.method === 'GET').length,
        PUT: attempts.filter(a => a.method === 'PUT').length,
        failed: attempts.filter(a => a.status >= 400).length,
      })
      console.log('ACTION STORAGE', JSON.stringify({ lookup, firstDrive: counts(t.attempts.slice(0, before)),
        recovery: counts(t.attempts.slice(before)), receiver: remote.requests }))
    } finally { await remote.close(); await t.close(); rmSync(directory, { recursive: true, force: true }) }
  })
}
