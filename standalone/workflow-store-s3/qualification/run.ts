import assert from 'node:assert/strict'
import { fork } from 'node:child_process'
import type { ChildProcess } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { open, realpath } from 'node:fs/promises'
import type { FileHandle } from 'node:fs/promises'
import { dirname, isAbsolute, relative, resolve, basename } from 'node:path'
import { fileURLToPath } from 'node:url'
import { PutObjectCommand, ListObjectsV2Command, DeleteObjectCommand } from '@aws-sdk/client-s3'
import type { WorkflowExecution, S3WorkflowStore } from '@candidate/workflow-store-s3'
import { boundedClient, recorder } from './metrics.js'
import type { Metric } from './metrics.js'
import { LIMITS } from './protocol.js'
import type { Config, Message, Command } from './protocol.js'

const sleep = (ms: number) => new Promise<void>(r => setTimeout(r, ms))
// Compiled file lives in qualification-dist/qualification, four levels below repo root.
const sourceRoot = resolve(dirname(fileURLToPath(import.meta.url)), '../../../..')
export async function privateCapture(path: string | undefined) {
  if (!path || !isAbsolute(path)) throw new Error('Absolute external capture required')
  const parent = await realpath(dirname(path))
  const destination = resolve(parent, basename(path))
  const rel = relative(sourceRoot, destination)
  if (!rel.startsWith('../')) throw new Error('Capture must be outside source')
  return open(destination, 'wx', 0o600)
}
export function providerConfig(env: NodeJS.ProcessEnv = process.env): Config {
  if (env.S3_QUALIFY_WRITE !== 'I_ACCEPT_ISOLATED_TEST_WRITES') throw new Error('Explicit consent required')
  for (const suffix of ['ENDPOINT', 'BUCKET', 'PREFIX', 'ACCESS_KEY_ID', 'SECRET_ACCESS_KEY'])
    if (!env[`S3_QUALIFY_${suffix}`]) throw new Error('Missing qualification configuration')
  const endpoint = new URL(env.S3_QUALIFY_ENDPOINT!)
  if (endpoint.protocol !== 'https:' || endpoint.username || endpoint.password || endpoint.search || endpoint.hash || endpoint.pathname !== '/') throw new Error('Private HTTPS endpoint required')
  if (!/^qualification\/[a-zA-Z0-9_-]{1,64}\/$/.test(env.S3_QUALIFY_PREFIX!)) throw new Error('Prefix must be qualification/<name>/')
  if (!/^[a-zA-Z0-9][a-zA-Z0-9.-]{0,62}$/.test(env.S3_QUALIFY_BUCKET!)) throw new Error('Invalid bucket')
  return { endpoint: endpoint.href, bucket: env.S3_QUALIFY_BUCKET!, prefix: env.S3_QUALIFY_PREFIX!, credentials: {
    accessKeyId: env.S3_QUALIFY_ACCESS_KEY_ID!, secretAccessKey: env.S3_QUALIFY_SECRET_ACCESS_KEY!,
    ...(env.S3_QUALIFY_SESSION_TOKEN ? { sessionToken: env.S3_QUALIFY_SESSION_TOKEN } : {}),
  } }
}
interface Snapshot { run: WorkflowExecution; events: Awaited<ReturnType<S3WorkflowStore['readEvents']>>; pending?: unknown }
interface Record { action: string; metrics: Metric[]; latencyMs: number }
export interface Accounting { attempt: string; cleanupStatus: 'unverified-no-authority' | 'unverified-cleanup-failed' | 'verified-empty'; cleanupSucceeded: boolean; records: Record[]; adminMetrics: Metric[]; totalLatencyMs: number; interruptedMetricsMayBeIncomplete: boolean }
interface Options {
  observe?: (accounting: Accounting) => void
  /** Local test hooks are never read from provider environment or argv. */
  fault?: (phase: string, expireDeadline: () => void) => void
}
export async function runQualification(base: Config, options: Options = {}) {
  const attempt = randomUUID(); const config = { ...base, prefix: `${base.prefix}${attempt}/` }
  const record = recorder()
  const admin = boundedClient({ endpoint: config.endpoint, region: 'auto', forcePathStyle: true, credentials: config.credentials }, record, LIMITS.adminAttempts, LIMITS.timeoutMs, true)
  const Bucket = config.bucket; const marker = `${config.prefix}owner`
  let reserved = false; let cleanupSucceeded = false; let interruptedMetricsMayBeIncomplete = false; let turns = 0
  const records: Record[] = []; const children = new Set<ChildProcess>(); const start = performance.now()
  let deadlineExpired = false
  function expireDeadline() {
    deadlineExpired = true
    if (children.size) interruptedMetricsMayBeIncomplete = true
    for (const child of children) child.kill('SIGKILL')
  }
  const deadline = setTimeout(expireDeadline, LIMITS.totalMs)
  const inject = (phase: string) => options.fault?.(phase, expireDeadline)
  function assertDeadline() {
    if (deadlineExpired || performance.now() - start >= LIMITS.totalMs) throw new Error('Qualification deadline exceeded')
  }
  function launch(action: string, runId: string, mode?: string, value?: unknown) {
    assertDeadline()
    if (++turns > LIMITS.turns) throw new Error('Qualification budget exceeded')
    const child = fork(new URL('./worker.js', import.meta.url), [], { stdio: ['ignore', 'ignore', 'ignore', 'ipc'], env: {
      PATH: process.env.PATH,
      ...(process.env.NODE_EXTRA_CA_CERTS ? { NODE_EXTRA_CA_CERTS: process.env.NODE_EXTRA_CA_CERTS } : {}),
    } })
    children.add(child)
    const turnNumber = turns
    const began = performance.now(); const queue: Message[] = []
    let waiting: ((m: Message | undefined) => void) | undefined; let ended = false
    const timeout = setTimeout(() => { interruptedMetricsMayBeIncomplete = true; child.kill('SIGKILL') }, LIMITS.childMs)
    child.on('message', (message: Message) => { if (waiting) { const w = waiting; waiting = undefined; w(message) } else queue.push(message) })
    const exit = new Promise<void>(r => child.once('exit', () => {
      clearTimeout(timeout); children.delete(child); ended = true; waiting?.(undefined); waiting = undefined; r()
    }))
    child.on('error', () => { child.kill('SIGKILL') })
    const command: Command = { config, action, runId, mode, value }; child.send(command)
    return { child, exit, async next() {
      const message = queue.shift() ?? (ended ? undefined : await new Promise<Message | undefined>(r => { waiting = r }))
      if (message?.metrics) {
        // Ready snapshots are replaced by final snapshots, never double counted.
        const previous = records.findIndex(r => r.action === `${turnNumber}:${action}`)
        if (previous !== -1) records.splice(previous, 1)
        records.push({ action: `${turnNumber}:${action}`, metrics: message.metrics, latencyMs: performance.now() - began })
      }
      if (message) inject(`message:${action}:${message.kind}`)
      assertDeadline()
      if (!message || message.kind === 'failed') throw new Error('Qualification child failed')
      return message
    } }
  }
  async function turn<T = unknown>(action: string, runId: string, mode?: string): Promise<T> {
    const p = launch(action, runId, mode)
    const message = await p.next(); assert.equal(message.kind, 'done'); await p.exit
    return message.value as T
  }
  const inspect = (id: string) => turn<Snapshot>('inspect', id)
  try {
    await admin.send(new PutObjectCommand({ Bucket, Key: marker, Body: attempt, IfNoneMatch: '*' }))
    reserved = true
    inject('reserved')
    // Explicitly prove create-only behavior without writing a different value.
    await assert.rejects(admin.send(new PutObjectCommand({ Bucket, Key: marker, Body: attempt, IfNoneMatch: '*' })), (e: unknown) => {
      return !!e && typeof e === 'object' && '$metadata' in e && (e.$metadata as { httpStatusCode?: number }).httpStatusCode === 412
    })
    await turn('create', 'answer', 'answer')
    assert.equal(await turn('answer', 'answer'), 'not-waiting')
    assert.equal(await turn('drive', 'answer', 'answer'), 'paused')
    const paused = await inspect('answer')
    inject('admission')
    assert.equal(await turn('answer', 'answer'), 'delivered')
    const admitted = await inspect('answer')
    assert.deepEqual(admitted.events, paused.events); assert.ok(admitted.pending)
    if (options.fault) {
      inject('resolution')
      await assert.rejects(turn('drive', 'answer', 'answer'))
      const interrupted = await inspect('answer'); assert.deepEqual(interrupted.pending, admitted.pending); assert.deepEqual(interrupted.events, paused.events)
    }
    assert.equal(await turn('drive', 'answer', 'answer'), 'finished')
    const final = await inspect('answer')
    assert.deepEqual(final.run.input, { original: 'answer' })
    assert.equal(final.run.createdAt, paused.run.createdAt)
    assert.deepEqual(final.run.output, { original: { runId: 'answer', preserved: true }, answer: { exact: ['answer', 17, false, null] } })
    assert.deepEqual(final.events.slice(0, paused.events.length), paused.events)
    assert.equal(final.events.filter(e => e.eventType === 'SIGNAL_RESOLVED').length, 1)
    assert.equal(final.events.filter(e => e.eventType === 'RUN_FINISHED').length, 1); assert.equal(final.pending, undefined)

    await turn('create', 'approval', 'approval'); assert.equal(await turn('drive', 'approval', 'approval'), 'paused')
    const approval = await turn('approval', 'approval'); assert.equal(await turn('drive', 'approval', 'approval'), 'finished')
    const approved = await inspect('approval'); assert.deepEqual(approved.run.output, approval)
    assert.equal(approved.events.filter(e => e.eventType === 'APPROVAL_RESOLVED').length, 1); assert.equal(approved.pending, undefined)

    await turn('create', 'crash', 'crash')
    const crashing = launch('crash', 'crash', 'crash'); assert.equal((await crashing.next()).kind, 'ready')
    crashing.child.kill('SIGKILL'); await crashing.exit
    const crashed = await inspect('crash'); assert.ok(crashed.run.lease)
    await sleep(Math.max(0, crashed.run.lease.expiresAt - Date.now()) + 50)
    assert.equal(await turn('drive', 'crash', 'crash'), 'finished')
    const recovered = await inspect('crash'); assert.equal(recovered.run.output, 'recovered')
    assert.deepEqual(recovered.events.slice(0, crashed.events.length), crashed.events)
    assert.equal(recovered.events.filter(e => e.eventType === 'STEP_FINISHED').length, 2)

    await turn('create', 'stale', 'answer')
    const stale = launch('stale', 'stale'); const ready = await stale.next()
    const lease = ready.value as { expiresAt: number; generation: number }
    // A second OS process must not adopt a live generation.
    const liveCompetitor = launch('claim', 'stale')
    assert.equal((await liveCompetitor.next()).kind, 'claim-denied'); await liveCompetitor.exit
    await sleep(Math.max(0, lease.expiresAt - Date.now()) + 50)
    const contenders = [launch('claim', 'stale'), launch('claim', 'stale')]
    // A transport error, timeout or arbitrary worker failure is NOT a losing claim.
    const claims = await Promise.all(contenders.map(p => p.next()))
    assert.deepEqual(claims.map(c => c.kind).sort(), ['claim-denied', 'ready'])
    const winner = claims.findIndex(c => c.kind === 'ready')
    assert.notEqual((claims[winner].value as { generation: number }).generation, lease.generation)
    stale.child.send({ resume: true }); assert.deepEqual((await stale.next()).value, { denied: 5 }); await stale.exit
    const replacement = contenders[winner]
    replacement.child.send({ release: true }); assert.equal((await replacement.next()).kind, 'done')
    await Promise.all(contenders.map(p => p.exit))

    await turn('create', 'timer', 'timer'); assert.equal(await turn('drive', 'timer', 'timer'), 'paused')
    await turn('due', 'timer'); assert.equal(await turn('drive', 'timer', 'timer'), 'finished')
    assert.deepEqual((await inspect('timer')).run.output, { awake: true })
    await turn('create', 'long', 'long')
    const long = launch('long', 'long', 'long'); const longReady = await long.next()
    assert.equal(longReady.kind, 'ready')
    const initialLease = longReady.value as { owner: string; generation: number; expiresAt: number }
    await sleep(Math.max(0, initialLease.expiresAt - Date.now()) + 50)
    const renewed = await inspect('long')
    assert.equal(renewed.run.status, 'running'); assert.ok(renewed.run.lease)
    assert.equal(renewed.run.lease.owner, initialLease.owner)
    assert.equal(renewed.run.lease.generation, initialLease.generation)
    assert.ok(renewed.run.lease.expiresAt > initialLease.expiresAt)
    assert.ok(renewed.run.lease.expiresAt > Date.now())
    assert.equal(renewed.events.filter(e => e.eventType === 'RUN_FINISHED').length, 0)
    const longCompetitor = launch('claim', 'long')
    assert.equal((await longCompetitor.next()).kind, 'claim-denied'); await longCompetitor.exit
    long.child.send({ resume: true })
    const longDone = await long.next(); assert.equal(longDone.kind, 'done')
    assert.deepEqual(longDone.value, { status: 'finished', released: true }); await long.exit
    const longFinal = await inspect('long')
    assert.equal(longFinal.run.status, 'finished'); assert.equal(longFinal.run.lease, undefined)
    assert.deepEqual(longFinal.run.output, { renewed: true })
    assert.equal(longFinal.events.filter(e => e.eventType === 'RUN_FINISHED').length, 1)
    assert.equal(longFinal.events.filter(e => e.eventType === 'STEP_FINISHED').length, 1)
    assert.deepEqual(longFinal.events.slice(0, renewed.events.length), renewed.events)
    // One bounded discovery, not a scan before every drive.
    const discovered = await turn<WorkflowExecution[]>('discover', '')
    assert.ok(Array.isArray(discovered)); assert.equal(discovered.length, 6)
    assert.deepEqual(discovered.map(r => r.runId).sort(), ['answer', 'approval', 'crash', 'long', 'stale', 'timer'])
    inject('scenarios-complete')
    assertDeadline()
    return { pass: true as const, mode: options.fault ? 'controlled-local-injected' : 'provider', limits: LIMITS,
      gaps: ['No general exactly-once effects, global scheduler, sustained load or clock-skew qualification', 'Late receipt protocol remains covered by local standalone tests, not this provider command', 'Expected not-found and conflict responses are included in error totals', 'Bytes are entity bytes, not HTTP/TLS billing bytes; OTel API sink, no exporter qualification'] }
  } finally {
    clearTimeout(deadline)
    await Promise.all([...children].map(child => new Promise<void>(r => { child.once('exit', () => r()); interruptedMetricsMayBeIncomplete = true; child.kill('SIGKILL') })))
    try {
      if (reserved) {
        inject('cleanup')
        // Discover the entire attempt scope BEFORE any deletion. Bound pages,
        // keys, and tokens; fail closed on malformed/escaping discovery.
        const keys: string[] = []; const tokens = new Set<string>(); let token: string | undefined
        for (let pageNo = 0; ; pageNo++) {
          if (pageNo >= LIMITS.cleanupPages) throw new Error('Cleanup page bound')
          const page = await admin.send(new ListObjectsV2Command({ Bucket, Prefix: config.prefix, ContinuationToken: token, MaxKeys: LIMITS.cleanupKeys + 1 - keys.length }))
          for (const object of page.Contents ?? []) {
            assert.ok(object.Key); assert.ok(object.Key.startsWith(config.prefix)); assert.ok(!keys.includes(object.Key)); keys.push(object.Key)
            if (keys.length > LIMITS.cleanupKeys) throw new Error('Cleanup key bound')
          }
          if (!page.IsTruncated) break
          assert.ok(page.NextContinuationToken && !tokens.has(page.NextContinuationToken)); token = page.NextContinuationToken; tokens.add(token)
        }
        // Marker last. Never retry destructive calls, even ambiguous failures.
        keys.sort((a, b) => Number(a === marker) - Number(b === marker))
        for (const Key of keys) await admin.send(new DeleteObjectCommand({ Bucket, Key }))
        const remaining = await admin.send(new ListObjectsV2Command({ Bucket, Prefix: config.prefix, MaxKeys: 1 }))
        assert.equal(remaining.Contents?.length ?? 0, 0); assert.ok(!remaining.IsTruncated)
        cleanupSucceeded = true
      }
    } finally {
      admin.destroy()
      options.observe?.({ attempt, cleanupStatus: cleanupSucceeded ? 'verified-empty' : reserved ? 'unverified-cleanup-failed' : 'unverified-no-authority', cleanupSucceeded, records, adminMetrics: record.snapshot(), totalLatencyMs: performance.now() - start, interruptedMetricsMayBeIncomplete })
    }
  }
}
export async function qualificationReport(base: Config, options: Options & { capture?: FileHandle } = {}) {
  let accounting: Accounting | undefined
  let output: { pass: boolean; [key: string]: unknown }
  try { const result = await runQualification(base, { ...options, observe: a => { accounting = a; options.observe?.(a) } }); output = { ...result, ...accounting } }
  catch { output = { pass: false, mode: options.fault ? 'controlled-local-injected' : 'provider', limits: LIMITS, message: 'Qualification failed; credentials and SDK errors suppressed.', ...accounting } }
  if (options.capture) await options.capture.writeFile(`${JSON.stringify(output, null, 2)}\n`)
  return output
}
