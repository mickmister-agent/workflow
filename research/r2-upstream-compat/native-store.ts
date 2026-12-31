import { GetObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3'
import { LogConflictError } from '@tanstack/workflow-core'
import type { RunStore, RunState, WorkflowEvent } from '@tanstack/workflow-core'

// Bounded public RunStore experiment, NOT the fork adapter or a runtime store.
// One sequential driver at a time; ETag CAS rejects concurrent publication but
// does not fence callbacks. No discovery, leases, timers or scheduler here.
function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('Invalid object')
  return Object.fromEntries(Object.entries(value))
}
function text(value: unknown): string {
  if (typeof value !== 'string') throw new Error('Invalid string')
  return value
}
function number(value: unknown): number {
  if (typeof value !== 'number' || !Number.isFinite(value)) throw new Error('Invalid number')
  return value
}
function state(value: unknown): RunState | undefined {
  if (value === undefined) return undefined
  const v = object(value)
  const status = v.status
  if (status !== 'running' && status !== 'paused' && status !== 'finished' && status !== 'errored' && status !== 'aborted') throw new Error('Invalid status')
  const waiting = v.waitingFor === undefined ? undefined : object(v.waitingFor)
  return { runId: text(v.runId), workflowId: text(v.workflowId), workflowVersion: text(v.workflowVersion),
    status, input: v.input, output: v.output, createdAt: number(v.createdAt), updatedAt: number(v.updatedAt),
    waitingFor: waiting && { stepId: text(waiting.stepId), signalName: text(waiting.signalName) } }
}
// Only this experiment's event vocabulary is accepted. Unsupported workflows
// fail explicitly rather than claiming this is a general adapter implementation.
function event(value: unknown): WorkflowEvent {
  const v = object(value)
  const ts = number(v.ts)
  switch (v.type) {
    case 'STEP_FINISHED': return { type: v.type, ts, stepId: text(v.stepId), result: v.result }
    case 'SIGNAL_AWAITED': return { type: v.type, ts, stepId: text(v.stepId), name: text(v.name) }
    case 'SIGNAL_RESOLVED': return { type: v.type, ts, stepId: text(v.stepId), name: text(v.name), signalId: text(v.signalId), payload: v.payload }
    case 'RUN_FINISHED': return { type: v.type, ts, runId: text(v.runId), output: v.output }
    default: throw new Error(`Unsupported event: ${String(v.type)}`)
  }
}
export function nativeStore(client: S3Client, interrupted: (error: unknown) => never): RunStore {
  let poisoned = false
  function healthy() { if (poisoned) throw new Error('Drive interrupted') }
  async function load(runId: string) {
    healthy()
    try {
      const response = await client.send(new GetObjectCommand({ Bucket: 'bucket', Key: `native/${runId}` }))
      const raw: unknown = JSON.parse(await response.Body!.transformToString())
      const v = object(raw)
      if (!Array.isArray(v.events)) throw new Error('Invalid events')
      return { state: state(v.state), events: v.events.map(event), etag: response.ETag }
    } catch (error) {
      if (error instanceof Error && error.name === 'NoSuchKey') return { state: undefined, events: [], etag: undefined }
      throw error
    }
  }
  async function save(runId: string, loaded: Awaited<ReturnType<typeof load>>) {
    healthy()
    try {
      await client.send(new PutObjectCommand({ Bucket: 'bucket', Key: `native/${runId}`,
        Body: JSON.stringify({ state: loaded.state, events: loaded.events }),
        ...(loaded.etag ? { IfMatch: loaded.etag } : { IfNoneMatch: '*' }) }))
    } catch (error) { poisoned = true; interrupted(error) }
  }
  return {
    async getRunState(id) { return (await load(id)).state },
    async getEvents(id) { return (await load(id)).events },
    async setRunState(id, next) { const v = await load(id); v.state = next; await save(id, v) },
    async appendEvent(id, index, next) {
      const v = await load(id)
      if (v.events.length !== index) throw new LogConflictError(id, index, v.events[index])
      v.events.push(next); await save(id, v)
    },
    async deleteRun() { throw new Error('Deletion intentionally unsupported: preserve history') },
  }
}
