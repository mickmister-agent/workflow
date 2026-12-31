import assert from 'node:assert/strict'
import { test } from 'node:test'
import { mkdtemp, readFile, rm, stat, symlink } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { spawn, execFileSync } from 'node:child_process'
import { createServer } from 'node:https'
import { request } from 'node:http'
import type { AddressInfo } from 'node:net'
import { localS3 } from '../test/transport.js'
import { privateCapture, providerConfig, qualificationReport } from './run.js'
import type { Config } from './protocol.js'
import type { Metric } from './metrics.js'

function total(metrics: Metric[], name: string, direction?: string) {
  return metrics.filter(m => m.name === name && (!direction || m.attributes.direction === direction)).reduce((n, m) => n + m.sum, 0)
}
const config = (endpoint: string): Config => ({ endpoint, bucket: 'bucket', prefix: 'qualification/local/', credentials: { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' } })

test('consent, HTTPS, exact namespace and exclusive private external capture', async () => {
  const env = { S3_QUALIFY_WRITE: 'I_ACCEPT_ISOLATED_TEST_WRITES', S3_QUALIFY_ENDPOINT: 'https://example.invalid', S3_QUALIFY_BUCKET: 'bucket', S3_QUALIFY_PREFIX: 'qualification/local/', S3_QUALIFY_ACCESS_KEY_ID: 'LOCAL_ONLY', S3_QUALIFY_SECRET_ACCESS_KEY: 'LOCAL_ONLY' }
  assert.equal(providerConfig(env).prefix, 'qualification/local/')
  for (const change of [{ S3_QUALIFY_WRITE: '' }, { S3_QUALIFY_ENDPOINT: 'http://localhost' }, { S3_QUALIFY_ENDPOINT: 'https://user:pass@example.invalid' }, { S3_QUALIFY_ENDPOINT: 'https://example.invalid/?secret=x' }, { S3_QUALIFY_PREFIX: 'production/' }, { S3_QUALIFY_PREFIX: 'qualification/a/../' }]) assert.throws(() => providerConfig({ ...env, ...change }))
  await assert.rejects(privateCapture(undefined)); await assert.rejects(privateCapture('relative.json'))
  await assert.rejects(privateCapture(resolve('capture.json')))
  const dir = await mkdtemp(join(tmpdir(), 'standalone-qualification-'))
  try {
    const path = join(dir, 'private.json'); const capture = await privateCapture(path)
    await capture.writeFile('{}'); await capture.close()
    assert.equal((await stat(path)).mode & 0o777, 0o600)
    await assert.rejects(privateCapture(path))
    await symlink(path, join(dir, 'symlink.json')); await assert.rejects(privateCapture(join(dir, 'symlink.json')))
  } finally { await rm(dir, { recursive: true }) }
})

test('fresh OS processes, injected resolution loss, bounded cleanup and exact OTel accounting', { timeout: 240000 }, async () => {
  const s3 = await localS3()
  // A sibling attempt and a non-qualification object must never be deleted.
  s3.objects.set('qualification/local/sibling/keep', { body: 'keep', etag: '"keep"' })
  s3.objects.set('production/keep', { body: 'keep', etag: '"keep"' })
  try {
    let accounting: { records: Array<{ action: string; metrics: Metric[] }>; adminMetrics: Metric[]; cleanupSucceeded: boolean } | undefined
    const output = await qualificationReport(config(s3.endpoint), { fault: phase => { if (phase === 'admission') s3.losePut(); if (phase === 'resolution') s3.interruptResolution() }, observe: a => { accounting = a } })
    assert.equal(output.pass, true, JSON.stringify(output))
    assert.ok(accounting?.cleanupSucceeded)
    // The ready snapshot must be replaced by the final long-drive accounting.
    const longRecords = accounting.records.filter(r => r.action.endsWith(':long'))
    assert.equal(longRecords.length, 1)
    assert.ok(total(longRecords[0].metrics, 'workflow.s3.request.attempts') > 10)
    const metrics = [...accounting.adminMetrics, ...accounting.records.flatMap(r => r.metrics)]
    assert.equal(total(metrics, 'workflow.s3.request.attempts'), s3.attempts.length)
    assert.equal(total(metrics, 'workflow.s3.request.bytes', 'sent'), s3.attempts.reduce((n, a) => n + a.bytes, 0))
    assert.equal(total(metrics, 'workflow.s3.request.bytes', 'received'), s3.attempts.reduce((n, a) => n + a.receivedBytes, 0))
    assert.equal(total(metrics, 'workflow.s3.request.errors'), s3.attempts.filter(a => a.status >= 400 || a.status === 0).length)
    assert.deepEqual([...s3.objects.keys()].sort(), ['production/keep', 'qualification/local/sibling/keep'])
    const text = JSON.stringify(output)
    for (const secret of ['LOCAL_ONLY', s3.endpoint, 'exact feedback', 'original', 'production/keep']) assert.ok(!text.includes(secret))
    console.log('controlled-local-injected qualification totals', { attempts: s3.attempts.length, sent: total(metrics, 'workflow.s3.request.bytes', 'sent'), received: total(metrics, 'workflow.s3.request.bytes', 'received'), errors: total(metrics, 'workflow.s3.request.errors') })
  } finally { await s3.close() }
})

test('post-reservation failure cleans only the owned scope and captures sanitized final accounting', { timeout: 15000 }, async () => {
  const s3 = await localS3(); const dir = await mkdtemp(join(tmpdir(), 'qualification-failure-'))
  const path = join(dir, 'failure.json'); const capture = await privateCapture(path)
  s3.objects.set('qualification/local/sibling/keep', { body: 'keep', etag: '"keep"' })
  try {
    const output = await qualificationReport(config(s3.endpoint), { capture, fault: phase => { if (phase === 'reserved') throw new Error('LOCAL_ONLY secret-like diagnostic') } })
    assert.equal(output.pass, false); assert.equal(output.cleanupSucceeded, true)
    assert.deepEqual([...s3.objects.keys()], ['qualification/local/sibling/keep'])
    const text = await readFile(path, 'utf8'); assert.ok(!text.includes('LOCAL_ONLY')); assert.equal(JSON.parse(text).cleanupSucceeded, true)
    assert.equal((await stat(path)).mode & 0o777, 0o600)
    assert.equal(s3.attempts.filter(a => a.method === 'DELETE').length, 1)
  } finally { await capture.close(); await s3.close(); await rm(dir, { recursive: true }) }
})

test('lost reservation acknowledgment retains the committed object without cleanup authority or retries', { timeout: 15000 }, async () => {
  const s3 = await localS3(); const dir = await mkdtemp(join(tmpdir(), 'qualification-reservation-'))
  const path = join(dir, 'failure.json'); const capture = await privateCapture(path)
  s3.losePut()
  try {
    const output = await qualificationReport(config(s3.endpoint), { capture })
    const saved = JSON.parse(await readFile(path, 'utf8'))
    assert.deepEqual(saved, output)
    assert.equal(saved.pass, false); assert.equal(saved.cleanupSucceeded, false)
    assert.equal(saved.cleanupStatus, 'unverified-no-authority')
    assert.equal(saved.interruptedMetricsMayBeIncomplete, false)
    assert.equal(s3.attempts.length, 1); assert.equal(s3.attempts[0].method, 'PUT'); assert.equal(s3.attempts[0].status, 0)
    assert.equal(s3.objects.size, 1)
    assert.equal(s3.objects.get(`qualification/local/${saved.attempt}/owner`)?.body, saved.attempt)
    assert.equal(total(saved.adminMetrics as Metric[], 'workflow.s3.request.attempts'), 1)
    assert.ok(!JSON.stringify(saved).includes('LOCAL_ONLY'))
  } finally { await capture.close(); await s3.close(); await rm(dir, { recursive: true }) }
})

test('overall deadline kills active children with incomplete accounting and cannot report success', { timeout: 15000 }, async () => {
  const s3 = await localS3(); const dir = await mkdtemp(join(tmpdir(), 'qualification-deadline-'))
  const path = join(dir, 'failure.json'); const capture = await privateCapture(path)
  let expired = false
  try {
    const output = await qualificationReport(config(s3.endpoint), { capture, fault: (phase, expire) => {
      // A real fresh process has sent its final metrics but remains tracked until exit.
      if (phase === 'message:create:done') { expired = true; expire() }
    } })
    const saved = JSON.parse(await readFile(path, 'utf8')); assert.deepEqual(saved, output)
    assert.ok(expired); assert.equal(saved.pass, false)
    assert.equal(saved.interruptedMetricsMayBeIncomplete, true)
    assert.equal(saved.cleanupSucceeded, true); assert.equal(saved.cleanupStatus, 'verified-empty')
    assert.equal(s3.objects.size, 0)
    assert.ok(!JSON.stringify(saved).includes('LOCAL_ONLY'))
  } finally { await capture.close(); await s3.close(); await rm(dir, { recursive: true }) }
})

test('deadline without active children still fails, without claiming interrupted metrics', { timeout: 15000 }, async () => {
  const s3 = await localS3()
  try {
    const output = await qualificationReport(config(s3.endpoint), { fault: (phase, expire) => { if (phase === 'reserved') expire() } })
    assert.equal(output.pass, false); assert.equal(output.interruptedMetricsMayBeIncomplete, false)
    assert.equal(output.cleanupStatus, 'verified-empty'); assert.equal(s3.objects.size, 0)
  } finally { await s3.close() }
})

test('deadline after all scenarios cannot produce a successful final capture', { timeout: 240000 }, async () => {
  const s3 = await localS3(); const dir = await mkdtemp(join(tmpdir(), 'qualification-completion-deadline-'))
  const path = join(dir, 'failure.json'); const capture = await privateCapture(path)
  let expired = false
  try {
    const output = await qualificationReport(config(s3.endpoint), { capture, fault: (phase, expire) => {
      if (phase === 'resolution') s3.interruptResolution()
      if (phase === 'scenarios-complete') { expired = true; expire() }
    } })
    const saved = JSON.parse(await readFile(path, 'utf8')); assert.deepEqual(saved, output)
    assert.ok(expired); assert.equal(saved.pass, false); assert.equal(saved.interruptedMetricsMayBeIncomplete, false)
    assert.equal(saved.cleanupStatus, 'verified-empty'); assert.equal(s3.objects.size, 0)
  } finally { await capture.close(); await s3.close(); await rm(dir, { recursive: true }) }
})

test('live and takeover competing claims cannot pass on arbitrary transport failures', { timeout: 240000 }, async () => {
  for (const target of ['live', 'takeover']) {
    const s3 = await localS3(); let injected = false
    try {
      const output = await qualificationReport(config(s3.endpoint), { fault: phase => {
        if (phase === 'resolution') s3.interruptResolution()
        if ((!injected && target === 'live' && phase === 'message:stale:ready') ||
          (!injected && target === 'takeover' && phase === 'message:claim:claim-denied')) {
          injected = true; s3.failGet()
        }
      } })
      assert.ok(injected); assert.equal(output.pass, false, target)
      assert.equal(output.cleanupStatus, 'verified-empty'); assert.equal(s3.objects.size, 0)
      assert.ok(s3.attempts.some(a => a.method === 'GET' && a.status === 503))
    } finally { await s3.close() }
  }
})

test('cleanup discovery failure is fail-closed: no deletion and sanitized failure accounting', { timeout: 15000 }, async () => {
  const s3 = await localS3()
  try {
    const output = await qualificationReport(config(s3.endpoint), { fault: phase => { if (phase === 'reserved') { s3.truncateList(); throw new Error('LOCAL_ONLY must not leak') } } })
    assert.equal(output.pass, false); assert.equal(output.cleanupSucceeded, false)
    assert.equal(s3.attempts.filter(a => a.method === 'DELETE').length, 0)
    assert.ok(!JSON.stringify(output).includes('LOCAL_ONLY'))
  } finally { await s3.close() }
})

test('cleanup refuses escaping keys, repeated tokens and excessive keys; DELETE never retries', { timeout: 20000 }, async () => {
  for (const fault of ['escape', 'repeat', 'overflow', 'delete'] as const) {
    const s3 = await localS3()
    try {
      const output = await qualificationReport(config(s3.endpoint), { fault: phase => {
        if (phase === 'reserved') throw new Error('Stop after reservation')
        if (phase === 'cleanup') { if (fault === 'delete') s3.failDelete(); else s3.faultList(fault) }
      } })
      assert.equal(output.pass, false); assert.equal(output.cleanupSucceeded, false)
      assert.equal(s3.attempts.filter(a => a.method === 'DELETE').length, fault === 'delete' ? 1 : 0)
      assert.equal(s3.objects.size, 1)
    } finally { await s3.close() }
  }
})

test('full provider CLI over controlled HTTPS loopback, success and failure captures', { timeout: 240000 }, async () => {
  const dir = await mkdtemp(join(tmpdir(), 'qualification-cli-')); const s3 = await localS3()
  let failReservation = false
  execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', join(dir, 'key.pem'), '-out', join(dir, 'cert.pem'), '-days', '1', '-subj', '/CN=localhost', '-addext', 'subjectAltName=IP:127.0.0.1'], { stdio: 'ignore' })
  const proxy = createServer({ key: await readFile(join(dir, 'key.pem')), cert: await readFile(join(dir, 'cert.pem')) }, (req, res) => {
    if (failReservation && req.method === 'PUT') { res.writeHead(503, { 'content-type': 'application/xml' }); res.end('<Error><Code>SlowDown</Code></Error>'); return }
    const target = new URL(req.url!, s3.endpoint)
    const upstream = request(target, { method: req.method, headers: { ...req.headers, host: target.host } }, response => { res.writeHead(response.statusCode!, response.headers); response.pipe(res) })
    upstream.on('error', () => res.destroy()); req.pipe(upstream)
  })
  await new Promise<void>(r => proxy.listen(0, '127.0.0.1', r))
  const endpoint = `https://127.0.0.1:${(proxy.address() as AddressInfo).port}`
  async function cli(path: string) {
    return new Promise<{ code: number | null; output: string }>((done, reject) => {
      const child = spawn(process.execPath, [new URL('./cli.js', import.meta.url).pathname], { env: { PATH: process.env.PATH, NODE_EXTRA_CA_CERTS: join(dir, 'cert.pem'), S3_QUALIFY_WRITE: 'I_ACCEPT_ISOLATED_TEST_WRITES', S3_QUALIFY_ENDPOINT: endpoint, S3_QUALIFY_BUCKET: 'bucket', S3_QUALIFY_PREFIX: 'qualification/cli/', S3_QUALIFY_ACCESS_KEY_ID: 'LOCAL_ONLY', S3_QUALIFY_SECRET_ACCESS_KEY: 'LOCAL_ONLY', S3_QUALIFY_CAPTURE_PATH: path }, stdio: ['ignore', 'pipe', 'pipe'] })
      let output = ''; child.stdout.on('data', b => { output += String(b) }); child.stderr.on('data', b => { output += String(b) })
      const timeout = setTimeout(() => child.kill('SIGKILL'), 200000)
      child.on('error', reject); child.once('exit', code => { clearTimeout(timeout); done({ code, output }) })
    })
  }
  try {
    const path = join(dir, 'success.json'); const success = await cli(path)
    assert.equal(success.code, 0, success.output)
    const successCapture = JSON.parse(await readFile(path, 'utf8'))
    assert.equal(successCapture.pass, true); assert.equal(successCapture.cleanupStatus, 'verified-empty')
    const metrics = [...successCapture.adminMetrics, ...successCapture.records.flatMap((r: { metrics: Metric[] }) => r.metrics)] as Metric[]
    assert.equal(total(metrics, 'workflow.s3.request.attempts'), s3.attempts.length)
    assert.equal(total(metrics, 'workflow.s3.request.bytes', 'sent'), s3.attempts.reduce((n, a) => n + a.bytes, 0))
    assert.equal(total(metrics, 'workflow.s3.request.bytes', 'received'), s3.attempts.reduce((n, a) => n + a.receivedBytes, 0))
    assert.equal(total(metrics, 'workflow.s3.request.errors'), s3.attempts.filter(a => a.status >= 400 || a.status === 0).length)
    assert.equal(successCapture.records.filter((r: { action: string }) => r.action.endsWith(':long')).length, 1)
    assert.equal((await stat(path)).mode & 0o777, 0o600); assert.equal(s3.objects.size, 0)
    failReservation = true
    const failurePath = join(dir, 'failure.json'); const failure = await cli(failurePath)
    assert.equal(failure.code, 1)
    const failureCapture = JSON.parse(await readFile(failurePath, 'utf8'))
    assert.equal(failureCapture.pass, false); assert.equal(failureCapture.cleanupSucceeded, false)
    assert.equal(failureCapture.cleanupStatus, 'unverified-no-authority')
    assert.equal(s3.objects.size, 0)
    for (const text of [success.output, failure.output]) { assert.ok(!text.includes('LOCAL_ONLY')); assert.ok(!text.includes(endpoint)) }
    const attempts = s3.attempts.length
    const exclusive = await cli(path); assert.equal(exclusive.code, 1); assert.equal(s3.attempts.length, attempts)
  } finally { await new Promise<void>(r => proxy.close(() => r())); await s3.close(); await rm(dir, { recursive: true }) }
})
