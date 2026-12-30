import assert from 'node:assert/strict'
import { fork } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { open, realpath } from 'node:fs/promises'
import { dirname, isAbsolute, relative, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import {
  S3Client,
  PutObjectCommand,
  ListObjectsV2Command,
  DeleteObjectCommand,
} from '@aws-sdk/client-s3'
import { recorder, instrumentAdmin } from './metrics.mjs'

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
const sourceRoot = resolve(dirname(fileURLToPath(import.meta.url)), '../../..')

export async function privateCapture(path) {
  if (!path) return undefined
  if (!isAbsolute(path))
    throw new Error('Capture path must be absolute and outside source.')
  const parent = await realpath(dirname(path))
  const destination = resolve(parent, path.split('/').at(-1))
  const rel = relative(sourceRoot, destination)
  if (!rel.startsWith('../')) throw new Error('Capture must be outside source.')
  return open(destination, 'wx', 0o600) // Refuse symlinks/existing captures; never overwrite.
}

export async function runQualification(
  base,
  { fault, observe, progress, adminTimeoutMs = 30000 } = {},
) {
  const attempt = randomUUID()
  const config = { ...base, prefix: `${base.prefix}${attempt}/` }
  const adminRecord = recorder()
  const admin = new S3Client({
    endpoint: config.endpoint,
    region: 'auto',
    forcePathStyle: true,
    maxAttempts: 1,
    credentials: config.credentials,
  })
  instrumentAdmin(admin, adminRecord)
  // One attempt only, including cleanup DELETEs. Abort also bounds stalled
  // response bodies, not just connection/header establishment.
  const adminSend = (command) =>
    admin.send(command, { abortSignal: AbortSignal.timeout(adminTimeoutMs) })
  const Bucket = config.bucket
  const marker = `${config.prefix}owner`
  const records = []
  const children = new Set()
  let reserved = false
  const totalStart = performance.now()
  function launch(action, args) {
    progress?.(action)
    const turnStart = performance.now()
    const child = fork(new URL('./worker.mjs', import.meta.url), [], {
      stdio: ['ignore', 'ignore', 'ignore', 'ipc'],
      env: { PATH: process.env.PATH },
    })
    children.add(child)
    const queue = []
    let waiter
    let ended = false
    const timer = setTimeout(() => child.kill('SIGKILL'), 180000)
    child.on('message', (message) => {
      if (waiter) {
        const next = waiter
        waiter = undefined
        next(message)
      } else queue.push(message)
    })
    child.on('exit', () => {
      clearTimeout(timer)
      children.delete(child)
      ended = true
      if (waiter) {
        waiter({ kind: 'exited' })
        waiter = undefined
      }
    })
    const next = async () => {
      const message =
        queue.shift() ??
        (ended
          ? { kind: 'exited' }
          : await new Promise((r) => {
              waiter = r
            }))
      if (!['ready', 'done'].includes(message.kind)) {
        if (message.metrics)
          records.push({
            action,
            metrics: message.metrics,
            latencyMs: message.latencyMs,
          })
        throw new Error(`Qualification child failed: ${action}`)
      }
      if (message.kind === 'done')
        records.push({
          action,
          metrics: message.metrics,
          latencyMs: performance.now() - turnStart,
        })
      return message
    }
    child.send({ config, action, args })
    return { child, next }
  }
  async function turn(action, args) {
    const message = await launch(action, args).next()
    assert.equal(message.kind, 'done')
    return message.value
  }
  const inspect = (runId) => turn('inspect', { runId })
  const sweep = (args = {}) => turn('sweep', args)
  try {
    await adminSend(
      new PutObjectCommand({
        Bucket,
        Key: marker,
        Body: attempt,
        IfNoneMatch: '*',
      }),
    )
    reserved = true
    // Two separate original runs and exact answers, each phase in a new OS process.
    for (const runId of ['signal-one', 'signal-two']) {
      assert.equal(
        (
          await turn('start', {
            workflowId: 'qualification-signal',
            runId,
            input: { original: runId },
          })
        ).kind,
        'paused',
      )
      const paused = await inspect(runId)
      const delivery = {
        signalId: `${runId}-reply`,
        name: 'answer',
        payload: { exact: [runId, 17, false, null] },
        meta: { origin: 'qualification' },
      }
      fault?.('admission')
      const admitted = await turn('answer', { runId, delivery })
      assert.deepEqual(admitted.before, paused.execution)
      assert.deepEqual(admitted.pending, { signalDelivery: delivery })
      if (fault) {
        fault('resolution')
        assert.equal((await sweep()).recovered[0]?.kind, 'running')
        const interrupted = await inspect(runId)
        assert.deepEqual(interrupted.pending, { signalDelivery: delivery })
        assert.deepEqual(interrupted.execution.events, paused.execution.events)
      }
      assert.equal((await sweep()).recovered[0]?.kind, 'completed')
      const final = await inspect(runId)
      assert.equal(final.execution.run.runId, runId)
      assert.deepEqual(final.execution.run.input, { original: runId })
      assert.deepEqual(final.execution.run.output, {
        original: { runId, preserved: true },
        answer: delivery.payload,
      })
      assert.deepEqual(
        final.execution.events.slice(0, paused.execution.events.length),
        paused.execution.events,
      )
      assert.equal(
        final.execution.events.filter((e) => e.eventType === 'STEP_FINISHED')
          .length,
        1,
      )
      assert.equal(
        final.execution.events.filter((e) => e.eventType === 'SIGNAL_RESOLVED')
          .length,
        1,
      )
      assert.equal(final.pending, undefined)
    }
    // Real time deadline: wait until persisted deadline, not a forged future clock.
    assert.equal(
      (
        await turn('start', {
          workflowId: 'qualification-timer',
          runId: 'timer',
          input: { wakeAt: Date.now() + 15000 },
        })
      ).kind,
      'paused',
    )
    const timer = await inspect('timer')
    assert.ok(timer.state.waitingFor.deadline)
    await sleep(Math.max(0, timer.state.waitingFor.deadline - Date.now()) + 100)
    assert.equal(
      (await sweep({ maxRecoveredRuns: 0, maxTimers: 1 })).timers[0]?.kind,
      'completed',
    )
    assert.deepEqual((await inspect('timer')).execution.run.output, {
      awake: true,
    })

    // Kill a live native drive after a durable step but before the next checkpoint.
    const crashing = launch('crash', {
      workflowId: 'qualification-crash',
      runId: 'crash',
      input: {},
    })
    const crashReady = await crashing.next()
    records.push({ action: 'crash-before-kill', metrics: crashReady.metrics })
    // Kill immediately after the quiescent metric snapshot, before inspection can
    // leave time for another heartbeat attempt in the doomed process.
    const exited = new Promise((r) => crashing.child.once('exit', r))
    crashing.child.kill('SIGKILL')
    await exited
    const crashed = await inspect('crash')
    await sleep(
      Math.max(0, crashed.execution.run.lease.expiresAt - Date.now()) + 100,
    )
    assert.equal((await sweep()).recovered[0]?.kind, 'completed')
    const recovered = await inspect('crash')
    assert.equal(recovered.execution.run.output, 'recovered')
    assert.deepEqual(
      recovered.execution.events.slice(0, crashed.execution.events.length),
      crashed.execution.events,
    )
    assert.equal(
      recovered.execution.events.filter((e) => e.eventType === 'STEP_FINISHED')
        .length,
      2,
    )

    // Keep a stale process alive, replace it after actual expiry, then let it write.
    const stale = launch('stale-owner', { runId: 'stale' })
    const ready = await stale.next()
    await sleep(Math.max(0, ready.lease.expiresAt - Date.now()) + 100)
    assert.equal((await sweep()).recovered[0]?.kind, 'paused')
    const replacement = await inspect('stale')
    assert.ok(replacement.execution.events.length > 0)
    stale.child.send({ resume: true })
    const rejected = await stale.next()
    assert.equal(rejected.value.staleWritesRejected, 3)
    assert.deepEqual((await inspect('stale')).execution, replacement.execution)
    await turn('answer', {
      runId: 'stale',
      delivery: {
        signalId: 'stale-answer',
        name: 'answer',
        payload: 'replacement',
      },
    })
    assert.equal((await sweep()).recovered[0]?.kind, 'completed')
    assert.equal((await inspect('stale')).execution.run.status, 'finished')
    return {
      pass: true,
      attempt,
      mode: fault ? 'controlled-local' : 'provider',
      records,
      adminMetrics: adminRecord.snapshot(),
      totalLatencyMs: performance.now() - totalStart,
      limits: [
        '1MiB complete document default; full-document rewrites',
        'allow-only schedule overlap; scheduling not qualified here',
        'No exactly-once external effects or server-time lease expiry',
        'No sustained heartbeat, skew or large-namespace qualification',
      ],
    }
  } finally {
    progress?.('cleanup')
    await Promise.all(
      [...children].map(
        (child) =>
          new Promise((done) => {
            child.once('exit', done)
            child.kill('SIGKILL')
          }),
      ),
    )
    let cleanupSucceeded = false
    try {
      if (reserved) {
        // Only our freshly reserved UUID subtree. Never delete base prefix/other attempts.
        let token
        const ownedKeys = []
        do {
          const page = await adminSend(
            new ListObjectsV2Command({
              Bucket,
              Prefix: config.prefix,
              ContinuationToken: token,
            }),
          )
          for (const object of page.Contents ?? []) {
            assert.ok(object.Key.startsWith(config.prefix))
            ownedKeys.push(object.Key)
          }
          token = page.IsTruncated ? page.NextContinuationToken : undefined
          if (page.IsTruncated) assert.ok(token)
        } while (token)
        // Finish pagination before deleting (offset-style test transports must not skip keys).
        for (const Key of ownedKeys)
          await adminSend(new DeleteObjectCommand({ Bucket, Key }))
        const remaining = await adminSend(
          new ListObjectsV2Command({
            Bucket,
            Prefix: config.prefix,
            MaxKeys: 1,
          }),
        )
        assert.equal(remaining.Contents?.length ?? 0, 0)
      }
      cleanupSucceeded = true
    } finally {
      admin.destroy()
      observe?.({
        attempt,
        cleanupSucceeded,
        records,
        adminMetrics: adminRecord.snapshot(),
        totalLatencyMs: performance.now() - totalStart,
      })
    }
  }
}

// Shared by the CLI and local failure regressions. Never serialize thrown SDK
// errors (which may contain endpoint, signed headers, keys or response content).
export async function qualificationReport(base, { capture, ...options } = {}) {
  let accounting
  let output
  try {
    const result = await runQualification(base, {
      ...options,
      observe: (value) => {
        accounting = value
        options.observe?.(value)
      },
    })
    output = { ...result, ...accounting }
  } catch {
    output = {
      pass: false,
      message:
        'Runtime qualification failed; credentials and SDK errors suppressed.',
      ...accounting,
    }
  }
  if (capture) await capture.writeFile(`${JSON.stringify(output, null, 2)}\n`)
  return output
}

export function providerConfig() {
  if (process.env.S3_QUALIFY_WRITE !== 'I_ACCEPT_ISOLATED_TEST_WRITES')
    throw new Error('Explicit isolated-write consent required.')
  for (const name of [
    'ENDPOINT',
    'BUCKET',
    'PREFIX',
    'ACCESS_KEY_ID',
    'SECRET_ACCESS_KEY',
  ])
    if (!process.env[`S3_QUALIFY_${name}`])
      throw new Error(`Missing S3_QUALIFY_${name}`)
  const endpoint = new URL(process.env.S3_QUALIFY_ENDPOINT)
  if (
    endpoint.protocol !== 'https:' ||
    endpoint.username ||
    endpoint.password ||
    endpoint.search ||
    endpoint.hash
  )
    throw new Error('Private HTTPS endpoint required.')
  if (!/^qualification\/[a-zA-Z0-9_-]+\/$/.test(process.env.S3_QUALIFY_PREFIX))
    throw new Error('Prefix must be qualification/<isolated-name>/')
  return {
    endpoint: endpoint.href,
    bucket: process.env.S3_QUALIFY_BUCKET,
    prefix: process.env.S3_QUALIFY_PREFIX,
    credentials: {
      accessKeyId: process.env.S3_QUALIFY_ACCESS_KEY_ID,
      secretAccessKey: process.env.S3_QUALIFY_SECRET_ACCESS_KEY,
    },
  }
}
