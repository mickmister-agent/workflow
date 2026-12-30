import { Readable, Transform } from 'node:stream'
import {
  GetObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client,
} from '@aws-sdk/client-s3'
import { SpanStatusCode, metrics, trace } from '@opentelemetry/api'
import { LogConflictError } from '@tanstack/workflow-core'
import type { S3ClientConfig } from '@aws-sdk/client-s3'
import type { RunState } from '@tanstack/workflow-core'
import type {
  ClaimRunResult,
  CreateRunResult,
  DeliverSignalResult,
  PendingRunDelivery,
  RunWriteFence,
  ScheduleBucket,
  StoredWorkflowEvent,
  TimerWakeup,
  UpsertScheduleArgs,
  WorkflowExecution,
  WorkflowExecutionStore,
  WorkflowLease,
} from '@tanstack/workflow-runtime'

export class S3StoreConflictError extends Error {
  constructor() {
    super(
      'Conditional publication conflicted; reload before deciding whether to retry.',
    )
    this.name = 'S3StoreConflictError'
  }
}
export class S3StoreLimitError extends Error {
  constructor() {
    super('S3 store size or scan bound exceeded.')
    this.name = 'S3StoreLimitError'
  }
}
export interface S3WorkflowStoreOptions {
  bucket: string
  /** Dedicated private namespace. No other writers or lifecycle deletion permitted. */
  prefix: string
  client: Omit<S3ClientConfig, 'retryStrategy' | 'maxAttempts'>
  /** Required acknowledgement after provider qualification. Never bypasses conditions. */
  conditionalWrites: true
  maxObjectBytes?: number
  maxScanObjects?: number
  /** Default 1100ms; must be >=1000. Persisted pacing is advisory, CAS is authority. */
  writeIntervalMs?: number
}
interface Receipt {
  id: string
  envelope: PendingRunDelivery
  stepId: string
  historyIndex: number
  workflowVersion?: string
  consumed: boolean
}
interface Timer extends TimerWakeup {
  lease?: WorkflowLease
  claimAt?: number
}
interface RunData {
  run?: WorkflowExecution
  state?: RunState
  events: Array<StoredWorkflowEvent>
  generation: number
  receipts: Array<Receipt>
  timers: Array<Timer>
  deleted?: boolean
}
interface ScheduleData {
  definition: UpsertScheduleArgs
  buckets: Array<ScheduleBucket & { started: boolean; lease?: WorkflowLease }>
}
interface Document {
  schema: 1
  revision: string
  writtenAt: number
  run?: RunData
  schedule?: ScheduleData
}
interface Snapshot {
  doc: Document
  etag?: string
}
const emptyRun = (): RunData => ({
  events: [],
  generation: 0,
  receipts: [],
  timers: [],
})
const terminal = (run: WorkflowExecution) =>
  ['finished', 'errored', 'aborted'].includes(run.status)
const encode = (id: string) =>
  Array.from(new TextEncoder().encode(id), (b) =>
    b.toString(16).padStart(2, '0'),
  ).join('')
function validateJson(value: unknown, ancestors = new Set<object>()): void {
  if (
    value === null ||
    value === undefined ||
    typeof value === 'string' ||
    typeof value === 'boolean'
  )
    return
  if (typeof value === 'number' && Number.isFinite(value)) return
  if (typeof value !== 'object')
    throw new Error('Value is outside the supported JSON domain.')
  if (
    ancestors.has(value) ||
    (!Array.isArray(value) &&
      Object.getPrototypeOf(value) !== Object.prototype &&
      Object.getPrototypeOf(value) !== null)
  )
    throw new Error('Cycles and non-plain JSON objects are unsupported.')
  ancestors.add(value)
  if (Array.isArray(value)) {
    for (const item of value) {
      if (item === undefined)
        throw new Error('Undefined array entries are unsupported.')
      validateJson(item, ancestors)
    }
  } else {
    if (Object.getOwnPropertySymbols(value).length)
      throw new Error('Symbol properties are unsupported.')
    for (const descriptor of Object.values(
      Object.getOwnPropertyDescriptors(value),
    )) {
      if (descriptor.get || descriptor.set)
        throw new Error('JSON accessors are unsupported.')
      validateJson(descriptor.value, ancestors)
    }
  }
  ancestors.delete(value)
}
function canonical(value: unknown): string {
  validateJson(value)
  return JSON.stringify(value, (_key, item: unknown) =>
    item && typeof item === 'object' && !Array.isArray(item)
      ? Object.fromEntries(
          Object.entries(item).sort(([a], [b]) => a.localeCompare(b)),
        )
      : item,
  )
}
const equal = (a: unknown, b: unknown) => canonical(a) === canonical(b)
function statusCode(error: unknown): number | undefined {
  return (error as { $metadata?: { httpStatusCode?: number } } | null)
    ?.$metadata?.httpStatusCode
}
function validateClaim(args: { now: number; leaseMs: number; limit?: number }) {
  if (
    !Number.isFinite(args.now) ||
    !Number.isFinite(args.leaseMs) ||
    args.leaseMs <= 0 ||
    (args.limit !== undefined &&
      (!Number.isInteger(args.limit) || args.limit < 0))
  )
    throw new Error('Invalid claim bounds.')
}
function clearWait(data: RunData) {
  for (const state of [data.run, data.state]) {
    if (!state) continue
    state.status = 'running'
    delete state.awaiting
    delete state.waitingFor
    delete state.pendingApproval
  }
  if (data.run) delete data.run.wakeAt
}

/** Each mutation is one fresh GET and at most one conditional PUT; no automatic mutation retries. */
export function createS3WorkflowStore(
  options: S3WorkflowStoreOptions,
): WorkflowExecutionStore {
  const maxBytes = options.maxObjectBytes ?? 1024 * 1024
  const maxScan = options.maxScanObjects ?? 1000
  const interval = options.writeIntervalMs ?? 1100
  if (
    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- Validate untyped callers too.
    options.conditionalWrites !== true ||
    !options.bucket ||
    !/^[a-zA-Z0-9/_-]+\/$/.test(options.prefix) ||
    !Number.isInteger(maxBytes) ||
    maxBytes < 1024 ||
    maxBytes > 16 * 1024 * 1024 ||
    !Number.isInteger(maxScan) ||
    maxScan < 1 ||
    maxScan > 10000 ||
    !Number.isFinite(interval) ||
    interval < 1000
  )
    throw new Error(
      'Invalid S3 store options or unqualified conditional writes.',
    )
  // Refuse untyped custom strategies too: they can override maxAttempts.
  if ('retryStrategy' in options.client || 'maxAttempts' in options.client)
    throw new Error('Custom S3 retry configuration is unsupported.')
  const client = new S3Client({ ...options.client, maxAttempts: 1 })
  const meter = metrics.getMeter('@tanstack/workflow-store-s3')
  const attempts = meter.createCounter('workflow.s3.request.attempts')
  const bytes = meter.createCounter('workflow.s3.request.bytes', { unit: 'By' })
  const duration = meter.createHistogram('workflow.s3.request.duration', {
    unit: 'ms',
  })
  const errors = meter.createCounter('workflow.s3.request.errors')
  const conflicts = meter.createCounter('workflow.s3.request.conflicts')
  const tracer = trace.getTracer('@tanstack/workflow-store-s3')
  // Instrument the HTTP handler, not send(): count actual transport attempts and entity
  // bytes (including XML lists/errors), excluding HTTP headers/TLS framing. SDK retries off.
  const handler = client.config.requestHandler
  const handle = handler.handle.bind(handler)
  handler.handle = async (req, config) => {
    const operation =
      req.method === 'PUT' ? 'put' : req.query?.['list-type'] ? 'list' : 'get'
    const labels = { operation }
    attempts.add(1, labels)
    const body: unknown = req.body
    if (typeof body === 'string')
      bytes.add(Buffer.byteLength(body), { ...labels, direction: 'sent' })
    else if (body instanceof Uint8Array)
      bytes.add(body.byteLength, { ...labels, direction: 'sent' })
    const result = await handle(req, config)
    const received: unknown = result.response.body
    if (received instanceof Readable) {
      const counted = new Transform({
        transform(chunk: Buffer, _encoding, callback) {
          bytes.add(chunk.length, { ...labels, direction: 'received' })
          callback(null, chunk)
        },
      })
      received.on('error', (error: Error) => counted.destroy(error))
      result.response.body = received.pipe(counted)
    } else if (received instanceof Uint8Array)
      bytes.add(received.byteLength, { ...labels, direction: 'received' })
    return result
  }
  async function request<T>(
    operation: 'get' | 'put' | 'list',
    fn: () => Promise<T>,
  ): Promise<T> {
    return tracer.startActiveSpan(`s3.${operation}`, async (span) => {
      const start = performance.now()
      const labels = { operation }
      try {
        return await fn()
      } catch (error) {
        const code = statusCode(error)
        const kind =
          code === 412 || code === 409
            ? 'conflict'
            : code === 429 || code === 503
              ? 'throttle'
              : code === 404
                ? 'not_found'
                : 'other'
        errors.add(1, { ...labels, kind })
        if (kind === 'conflict') conflicts.add(1, labels)
        span.setStatus({ code: SpanStatusCode.ERROR })
        // Never record exception messages, keys, bucket names, payloads or endpoints.
        throw error
      } finally {
        duration.record(performance.now() - start, labels)
        span.end()
      }
    })
  }
  const keyFor = (kind: 'runs' | 'schedules', id: string) => {
    if (!id || new TextEncoder().encode(id).length > 256)
      throw new Error('IDs must contain 1..256 UTF-8 bytes.')
    return `${options.prefix}${kind}/${encode(id)}`
  }
  async function read(key: string): Promise<Snapshot> {
    try {
      return await request<Snapshot>('get', async () => {
        const response = await client.send(
          new GetObjectCommand({ Bucket: options.bucket, Key: key }),
        )
        if (
          !response.ETag ||
          !response.Body ||
          response.ContentLength === undefined ||
          response.ContentLength > maxBytes
        )
          throw new S3StoreLimitError()
        const body = await response.Body.transformToByteArray()
        if (body.length > maxBytes) throw new S3StoreLimitError()
        const doc = JSON.parse(new TextDecoder().decode(body)) as Document
        if (
          key.startsWith(`${options.prefix}runs/`)
            ? !doc.run || doc.schedule
            : !doc.schedule || doc.run
        )
          throw new Error('Invalid S3 store document kind.')
        if (
          // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- Persisted JSON is untrusted runtime data.
          doc.schema !== 1 ||
          !doc.revision ||
          !Number.isFinite(doc.writtenAt)
        )
          throw new Error('Unsupported S3 store document.')
        return { doc, etag: response.ETag }
      })
    } catch (error) {
      if (statusCode(error) === 404)
        return { doc: { schema: 1, revision: '', writtenAt: 0 } }
      throw error
    }
  }
  async function publish(
    key: string,
    snapshot: Snapshot,
    validate?: () => void,
  ) {
    const wait = snapshot.doc.writtenAt + interval - Date.now()
    if (wait > 0) await new Promise((resolve) => setTimeout(resolve, wait))
    validate?.()
    const doc = {
      ...snapshot.doc,
      revision: crypto.randomUUID(),
      writtenAt: Date.now(),
    }
    validateJson(doc)
    const body = JSON.stringify(doc)
    const size = new TextEncoder().encode(body).length
    if (size > maxBytes) throw new S3StoreLimitError()
    try {
      await request('put', async () => {
        await client.send(
          new PutObjectCommand({
            Bucket: options.bucket,
            Key: key,
            Body: body,
            ContentType: 'application/json',
            ...(snapshot.etag
              ? { IfMatch: snapshot.etag }
              : { IfNoneMatch: '*' }),
          }),
        )
      })
    } catch (error) {
      if (statusCode(error) === 412 || statusCode(error) === 409)
        throw new S3StoreConflictError()
      if (statusCode(error) === 429 || statusCode(error) === 503) throw error
      // One reconciliation read, never a blind PUT retry. A later superseding revision is ambiguous.
      try {
        if ((await read(key)).doc.revision === doc.revision) return
      } catch {
        /* Preserve original failure. */
      }
      throw error
    }
  }
  function fence(data: RunData, value?: RunWriteFence) {
    if (data.deleted) throw new Error('Run permanently deleted.')
    if (!value) {
      if (data.generation > 0 || data.receipts.length > 0)
        throw new Error('Runtime write requires a generation fence.')
      return
    }
    const lease = data.run?.lease
    if (
      !lease ||
      lease.owner !== value.owner ||
      lease.generation !== value.generation ||
      lease.expiresAt <= Date.now()
    )
      throw new Error('Stale or expired lease generation.')
  }
  async function mutate<T>(
    id: string,
    fn: (data: RunData) => { value: T; changed: boolean },
    valueFence?: RunWriteFence,
  ) {
    const key = keyFor('runs', id)
    const snapshot = await read(key)
    const data = snapshot.doc.run ?? emptyRun()
    if (data.run && data.run.runId !== id)
      throw new Error('Run identity does not match object key.')
    if (data.deleted) throw new Error('Run permanently deleted.')
    snapshot.doc.run = data
    const original = structuredClone(data)
    const result = fn(data)
    if (result.changed)
      await publish(
        key,
        snapshot,
        valueFence ? () => fence(original, valueFence) : undefined,
      )
    return result.value
  }
  async function scan(
    kind: 'runs' | 'schedules',
  ): Promise<Array<{ key: string; snapshot: Snapshot }>> {
    const keys: Array<string> = []
    let token: string | undefined
    do {
      const page = await request('list', async () => {
        const response = await client.send(
          new ListObjectsV2Command({
            Bucket: options.bucket,
            Prefix: `${options.prefix}${kind}/`,
            ContinuationToken: token,
            MaxKeys: Math.min(1000, maxScan + 1 - keys.length),
          }),
        )
        return response
      })
      for (const item of page.Contents ?? []) if (item.Key) keys.push(item.Key)
      if (keys.length > maxScan) throw new S3StoreLimitError()
      token = page.IsTruncated ? page.NextContinuationToken : undefined
      if (page.IsTruncated && !token) throw new Error('Invalid S3 pagination.')
    } while (token)
    const result = []
    for (const key of keys) result.push({ key, snapshot: await read(key) })
    return result
  }
  async function dataFor(id: string) {
    const data = (await read(keyFor('runs', id))).doc.run
    return data?.deleted ? undefined : data
  }
  const changed = <T>(value: T) => ({ value, changed: true })
  const unchanged = <T>(value: T) => ({ value, changed: false })
  const store: WorkflowExecutionStore = {
    createRun: (args) =>
      mutate<CreateRunResult>(args.runId, (data) => {
        if (data.run)
          return unchanged({ kind: 'existing' as const, run: data.run })
        data.run = {
          runId: args.runId,
          workflowId: args.workflowId,
          workflowVersion: args.workflowVersion,
          input: args.input,
          status: 'queued',
          createdAt: args.now,
          updatedAt: args.now,
        }
        return changed({ kind: 'created' as const, run: data.run })
      }),
    loadRun: async (id) => (await dataFor(id))?.run,
    loadRunState: async (id) => (await dataFor(id))?.state,
    loadExecution: async (id) => {
      const data = await dataFor(id)
      return data?.run ? { run: data.run, events: data.events } : undefined
    },
    getRunTimeline: async (id) => store.loadExecution(id),
    loadPendingDelivery: async (id) =>
      (await dataFor(id))?.receipts.find((r) => !r.consumed)?.envelope,
    readEvents: async (args) =>
      (await dataFor(args.runId))?.events.slice(args.fromIndex ?? 0) ?? [],
    saveRunState: (args) =>
      mutate(
        args.state.runId,
        (data) => {
          fence(data, args.fence)
          if (data.receipts.some((r) => !r.consumed))
            throw new Error('Resolve pending delivery before saving state.')
          const lease = data.run?.lease
          data.state = {
            ...args.state,
            updatedAt: Math.max(data.run?.updatedAt ?? 0, args.state.updatedAt),
          }
          data.run = { ...data.state, lease }
          // Persist the timer obligation with the pause itself, not in a later
          // driver call which a crash could skip forever.
          const wait = args.state.waitingFor
          if (
            args.state.status === 'paused' &&
            wait?.signalName === '__timer' &&
            wait.deadline !== undefined
          ) {
            const signalId = `timer:${args.state.runId}:${wait.stepId}:${wait.deadline}`
            if (!Number.isFinite(wait.deadline))
              throw new Error('Invalid timer deadline.')
            if (!data.timers.some((timer) => timer.signalId === signalId))
              data.timers.push({
                runId: args.state.runId,
                workflowId: args.state.workflowId,
                workflowVersion: args.state.workflowVersion,
                signalId,
                wakeAt: wait.deadline,
              })
            data.run.wakeAt = wait.deadline
          }
          return changed(undefined)
        },
        args.fence,
      ),
    deleteRun: (id) =>
      mutate(id, (data) => {
        if (data.run?.lease && data.run.lease.expiresAt > Date.now())
          throw new Error('Cannot delete a leased run.')
        // Retained tombstone prevents ABA / resurrection by stale workers. No DeleteObject.
        Object.assign(data, emptyRun(), {
          deleted: true,
          run: undefined,
          state: undefined,
        })
        return changed(undefined)
      }),
    appendEvents: (args) =>
      mutate(
        args.runId,
        (data) => {
          fence(data, args.fence)
          if (data.events.length !== args.expectedNextIndex)
            throw new LogConflictError(
              args.runId,
              args.expectedNextIndex,
              data.events[args.expectedNextIndex]?.event,
            )
          for (const event of args.events) {
            if (
              data.receipts.some((r) => !r.consumed) &&
              event.type !== 'SIGNAL_RESOLVED' &&
              event.type !== 'APPROVAL_RESOLVED'
            )
              throw new Error(
                'Resolve pending delivery before extending history.',
              )
            if (
              event.type === 'SIGNAL_RESOLVED' ||
              event.type === 'APPROVAL_RESOLVED'
            ) {
              const id =
                event.type === 'SIGNAL_RESOLVED'
                  ? `signal:${event.signalId}`
                  : `approval:${event.approvalId}`
              const receipt = data.receipts.find((r) => r.id === id)
              if (
                !receipt ||
                !args.fence ||
                receipt.consumed ||
                receipt.historyIndex + 1 !== data.events.length ||
                receipt.workflowVersion !== data.run?.workflowVersion
              )
                throw new Error('Missing exact pending delivery target.')
              const expected = {
                type: event.type,
                ...(receipt.envelope.signalDelivery ??
                  receipt.envelope.approval),
                stepId: receipt.stepId,
              }
              const { ts: _ts, ...actual } = event
              if (!equal(actual, expected))
                throw new Error('Resolution differs from admitted envelope.')
              receipt.consumed = true
              clearWait(data)
              if (receipt.envelope.signalDelivery)
                data.timers = data.timers.filter(
                  (t) =>
                    t.signalId !== receipt.envelope.signalDelivery?.signalId,
                )
            }
            data.events.push({
              runId: args.runId,
              eventIndex: data.events.length,
              eventType: event.type,
              stepId: 'stepId' in event ? event.stepId : undefined,
              event,
              createdAt: event.ts,
            })
          }
          return {
            value: { nextIndex: data.events.length },
            changed: args.events.length > 0,
          }
        },
        args.fence,
      ),
    claimRun: (args) =>
      mutate<ClaimRunResult>(args.runId, (data) => {
        validateClaim(args)
        const run = data.run
        if (!run) return unchanged({ kind: 'not-found' as const })
        if (
          terminal(run) ||
          (run.lease &&
            run.lease.expiresAt > args.now &&
            run.lease.owner !== args.leaseOwner)
        )
          return unchanged({ kind: 'not-claimable' as const, run })
        if (
          !Number.isFinite(args.leaseMs) ||
          args.leaseMs <= 0 ||
          !Number.isSafeInteger(data.generation + 1)
        )
          throw new Error('Invalid lease.')
        run.lease = {
          owner: args.leaseOwner,
          generation: ++data.generation,
          expiresAt: args.now + args.leaseMs,
        }
        run.status = 'running'
        run.updatedAt = Math.max(run.updatedAt, args.now)
        return changed({ kind: 'claimed' as const, run })
      }),
    heartbeatRunLease: (args) =>
      mutate(
        args.runId,
        (data) => {
          fence(data, {
            owner: args.leaseOwner,
            generation: args.leaseGeneration ?? -1,
          })
          if (args.leaseMs <= 0 || !Number.isFinite(args.leaseMs))
            throw new Error('Invalid lease duration.')
          data.run!.lease!.expiresAt = Math.max(
            data.run!.lease!.expiresAt,
            args.now + args.leaseMs,
          )
          return changed(undefined)
        },
        { owner: args.leaseOwner, generation: args.leaseGeneration ?? -1 },
      ),
    releaseRunLease: (args) =>
      mutate(args.runId, (data) => {
        if (
          data.run?.lease?.owner !== args.leaseOwner ||
          data.run.lease.generation !== args.leaseGeneration
        )
          return unchanged(undefined)
        delete data.run.lease
        return changed(undefined)
      }),
    // Unfenced administrative finalization is intentionally unavailable.
    markRunPaused: () =>
      Promise.reject(
        new Error(
          'Use fenced saveRunState; unfenced administrative writes unsupported.',
        ),
      ),
    markRunFinished: () =>
      Promise.reject(
        new Error(
          'Use fenced saveRunState; unfenced administrative writes unsupported.',
        ),
      ),
    markRunErrored: () =>
      Promise.reject(
        new Error(
          'Use fenced saveRunState; unfenced administrative writes unsupported.',
        ),
      ),
    scheduleTimer: (args) =>
      mutate(
        args.runId,
        (data) => {
          fence(data, args.fence)
          const existing = data.timers.find((t) => t.signalId === args.signalId)
          if (existing) {
            if (existing.wakeAt !== args.wakeAt)
              throw new Error('Timer identity reused.')
            return unchanged(undefined)
          }
          data.timers.push({
            runId: args.runId,
            workflowId: args.workflowId,
            workflowVersion: args.workflowVersion,
            signalId: args.signalId,
            wakeAt: args.wakeAt,
          })
          if (data.run) data.run.wakeAt = args.wakeAt
          return changed(undefined)
        },
        args.fence,
      ),
    claimDueTimers: async (args) => {
      validateClaim(args)
      if (args.limit === 0) return []
      const candidates = (await scan('runs'))
        .flatMap(({ key, snapshot }) =>
          snapshot.doc.run?.deleted
            ? []
            : (snapshot.doc.run?.timers ?? []).map((timer) => ({
                key,
                snapshot,
                timer,
              })),
        )
        .filter(
          ({ timer }) =>
            timer.wakeAt <= args.now &&
            (!timer.lease || timer.lease.expiresAt <= args.now),
        )
        .sort(
          (a, b) =>
            (a.timer.claimAt ?? 0) - (b.timer.claimAt ?? 0) ||
            a.timer.wakeAt - b.timer.wakeAt ||
            a.key.localeCompare(b.key),
        )
      const result: Array<TimerWakeup> = []
      // Only one candidate per run snapshot: publishing the same ETag twice would conflict.
      const seen = new Set<string>()
      for (const { key, snapshot, timer } of candidates) {
        if (result.length >= args.limit) break
        if (seen.has(key)) continue
        seen.add(key)
        timer.lease = {
          owner: args.leaseOwner,
          expiresAt: args.now + args.leaseMs,
        }
        timer.claimAt = args.now
        await publish(key, snapshot)
        result.push(timer)
      }
      return result
    },
    releaseTimerLease: (args) =>
      mutate(args.runId, (data) => {
        const timer = data.timers.find((t) => t.signalId === args.signalId)
        if (
          timer?.lease?.owner !== args.leaseOwner ||
          timer.lease.expiresAt !== args.leaseExpiresAt
        )
          return unchanged(undefined)
        delete timer.lease
        return changed(undefined)
      }),
    deliverSignal: (args) =>
      admit(
        args.runId,
        `signal:${args.delivery.signalId}`,
        { signalDelivery: args.delivery },
        args.now,
      ),
    deliverApproval: (args) =>
      admit(
        args.runId,
        `approval:${args.approval.approvalId}`,
        { approval: args.approval },
        args.now,
      ),
    claimStaleRuns: async (args) => {
      validateClaim(args)
      if (args.limit === 0) return []
      const result = []
      const candidates = (await scan('runs')).flatMap(({ key, snapshot }) => {
        const data = snapshot.doc.run
        const run = data?.run
        return data &&
          !data.deleted &&
          run &&
          !terminal(run) &&
          (!run.lease || run.lease.expiresAt <= args.now) &&
          ['queued', 'running'].includes(run.status)
          ? [{ key, snapshot, data, run }]
          : []
      })
      candidates.sort(
        (a, b) =>
          a.run.updatedAt - b.run.updatedAt ||
          (a.run.runId < b.run.runId ? -1 : a.run.runId > b.run.runId ? 1 : 0),
      )
      // Persist rotation in the same CAS as the claim, as with Postgres's
      // updated_at ordering. A sweep reuses `now`; advance beyond every
      // observed candidate even on equal/future timestamps, not just LIST order.
      let claimAt = Math.max(
        args.now,
        ...candidates.map((c) => c.run.updatedAt),
      )
      for (const { key, snapshot, data, run } of candidates) {
        if (result.length >= args.limit) break
        run.lease = {
          owner: args.leaseOwner,
          generation: ++data.generation,
          expiresAt: args.now + args.leaseMs,
        }
        run.status = 'running'
        run.updatedAt = ++claimAt
        await publish(key, snapshot)
        result.push({ run, lease: run.lease })
      }
      return result
    },
    listRuns: async (args) => {
      if (!Number.isInteger(args.limit) || args.limit < 0)
        throw new Error('Invalid list limit.')
      if (args.limit === 0) return []
      const runs = (await scan('runs')).flatMap(({ key, snapshot }) =>
        snapshot.doc.run?.run && !snapshot.doc.run.deleted
          ? [{ key, run: snapshot.doc.run.run }]
          : [],
      )
      return runs
        .filter(
          ({ key, run }) =>
            (!args.cursor || key > keyFor('runs', args.cursor)) &&
            (!args.workflowId || run.workflowId === args.workflowId) &&
            (!args.status || run.status === args.status),
        )
        .sort((a, b) => a.key.localeCompare(b.key))
        .slice(0, args.limit)
        .map(({ run }) => {
          const {
            input: _input,
            output: _output,
            error: _error,
            lease: _lease,
            ...summary
          } = run
          return summary
        })
    },
    upsertSchedule: async (args) => {
      if (args.workflowId.includes(':') || args.scheduleId.includes(':'))
        throw new Error(
          'Schedule and workflow IDs cannot contain colons (deterministic run identity).',
        )
      if (args.overlapPolicy !== 'allow')
        throw new Error(
          'Only allow schedule overlap is supported; cross-run overlap policies require transactions.',
        )
      const key = keyFor('schedules', args.scheduleId)
      const snapshot = await read(key)
      const data = snapshot.doc.schedule ?? { definition: args, buckets: [] }
      if (data.definition.workflowId !== args.workflowId)
        throw new Error('Schedule workflow identity changed.')
      if (snapshot.doc.schedule && equal(data.definition, args)) return
      data.definition = args
      snapshot.doc.schedule = data
      await publish(key, snapshot)
    },
    claimDueScheduleBuckets: async (args) => {
      validateClaim(args)
      if (args.limit === 0) return []
      const result: Array<ScheduleBucket> = []
      for (const { key, snapshot } of await scan('schedules')) {
        if (result.length >= args.limit) break
        const data = snapshot.doc.schedule
        const def = data?.definition
        if (!data || !def) continue
        // Older admitted buckets must survive definition updates or disabling.
        let bucket = data.buckets.find(
          (b) => !b.started && (!b.lease || b.lease.expiresAt <= args.now),
        )
        if (!bucket) {
          if (
            !def.enabled ||
            def.nextFireAt === undefined ||
            def.nextFireAt > args.now
          )
            continue
          const bucketId = String(def.nextFireAt)
          if (data.buckets.some((b) => b.bucketId === bucketId)) continue
          bucket = {
            scheduleId: def.scheduleId,
            bucketId,
            workflowId: def.workflowId,
            workflowVersion: def.workflowVersion,
            runId: `${def.workflowId}:${def.scheduleId}:${bucketId}`,
            fireAt: def.nextFireAt,
            input: def.input,
            overlapPolicy: 'allow',
            started: false,
          }
          data.buckets.push(bucket)
        }
        bucket.lease = {
          owner: args.leaseOwner,
          expiresAt: args.now + args.leaseMs,
        }
        await publish(key, snapshot)
        result.push(bucket)
      }
      return result
    },
    markScheduleBucketStarted: async (args) => {
      const key = keyFor('schedules', args.scheduleId)
      const snapshot = await read(key)
      const bucket = snapshot.doc.schedule?.buckets.find(
        (b) => b.bucketId === args.bucketId,
      )
      if (!bucket || bucket.runId !== args.runId)
        throw new Error('Unknown schedule bucket.')
      if (bucket.started) return
      bucket.started = true
      delete bucket.lease
      await publish(key, snapshot)
    },
  }
  async function admit(
    runId: string,
    id: string,
    envelope: PendingRunDelivery,
    now: number,
  ) {
    validateJson(envelope)
    return mutate<DeliverSignalResult>(runId, (data) => {
      const run = data.run
      if (!run) return unchanged({ kind: 'not-found' as const })
      const old = data.receipts.find((r) => r.id === id)
      if (old) {
        if (!equal(old.envelope, envelope))
          throw new Error('Delivery identity reused with a different envelope.')
        return unchanged({ kind: 'duplicate' as const, run })
      }
      const signal = envelope.signalDelivery
      const approval = envelope.approval
      const event = data.events.at(-1)?.event
      if (
        terminal(run) ||
        run.status !== 'paused' ||
        (signal
          ? run.waitingFor?.signalName !== signal.name ||
            (signal.stepId !== undefined &&
              signal.stepId !== run.waitingFor.stepId)
          : run.pendingApproval?.approvalId !== approval?.approvalId)
      )
        return unchanged({ kind: 'not-waiting' as const, run })
      if (data.receipts.some((r) => !r.consumed))
        throw new Error('Another delivery is pending.')
      if (
        !event ||
        (signal
          ? event.type !== 'SIGNAL_AWAITED' ||
            event.name !== signal.name ||
            event.stepId !== run.waitingFor?.stepId
          : event.type !== 'APPROVAL_REQUESTED' ||
            event.approvalId !== approval?.approvalId ||
            event.stepId !== run.pendingApproval?.stepId) ||
        !('stepId' in event) ||
        !event.stepId
      )
        throw new Error(
          'Delivery requires the exact latest native historical wait.',
        )
      data.receipts.push({
        id,
        envelope,
        stepId: event.stepId,
        historyIndex: data.events.length - 1,
        workflowVersion: run.workflowVersion,
        consumed: false,
      })
      // Admission revokes a still-releasing paused driver before queuing recovery.
      delete run.lease
      run.status = 'queued'
      run.updatedAt = now
      return changed({ kind: 'delivered' as const, run })
    })
  }
  return store
}
