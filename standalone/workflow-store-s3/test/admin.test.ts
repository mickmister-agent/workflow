import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createWorkflow } from '@tanstack/workflow-core'
import { createS3WorkflowStore, claimSingleRun, S3StoreConflictError } from '@candidate/workflow-store-s3'
import { localS3 } from './transport.js'

test('native timer obligation, explicit timer admission and recovery, unsupported API refusal', { timeout: 30000 }, async () => {
  const s3 = await localS3()
  const store = createS3WorkflowStore({ bucket: 'bucket', prefix: 'timers/', conditionalWrites: true,
    client: { endpoint: s3.endpoint, region: 'auto', forcePathStyle: true,
      credentials: { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' } } })
  try {
    const workflow = createWorkflow({ id: 'timer', version: 'v1' }).handler(async ctx => {
      await ctx.sleepUntil(100, { id: 'nap' })
      return { awoke: true }
    })
    await store.createRun({ runId: 'timer', workflowId: 'timer', workflowVersion: 'v1', input: {}, now: Date.now() })
    const first = await claimSingleRun(store, { runId: 'timer', owner: 'first', leaseMs: 60000 })
    assert.equal((await first.drive(workflow))?.status, 'paused')
    const due = await store.claimDueTimers({ now: Date.now(), limit: 1, leaseOwner: 'timer-owner', leaseMs: 60000 })
    assert.equal(due.length, 1)
    const wait = (await store.loadRun('timer'))?.waitingFor
    assert.ok(wait)
    assert.equal((await store.deliverSignal({ runId: 'timer', now: Date.now(), delivery: {
      name: '__timer', stepId: wait.stepId, signalId: due[0].signalId, payload: undefined,
    } })).kind, 'delivered')
    const next = await claimSingleRun(store, { runId: 'timer', owner: 'next', leaseMs: 60000 })
    assert.deepEqual((await next.drive(workflow))?.output, { awoke: true })
    assert.deepEqual(await store.claimDueTimers({ now: Date.now() + 100000, limit: 1, leaseOwner: 'other', leaseMs: 1000 }), [])
    await assert.rejects(store.markRunFinished({ runId: 'timer', output: 'fake', now: Date.now() }), /unsupported/)
    await assert.rejects(store.upsertSchedule({ scheduleId: 'no', workflowId: 'timer', schedule: { kind: 'interval', everyMs: 1000 }, overlapPolicy: 'skip', enabled: true, now: Date.now() }), /Only allow/)
    const puts = s3.attempts.filter(a => a.method === 'PUT' && a.key.includes('runs/'))
    for (let i = 1; i < puts.length; i++) assert.ok(puts[i].at - puts[i - 1].at >= 1000)
    console.log('native timer measured', { get: s3.attempts.filter(a => a.method === 'GET').length, put: puts.length })
  } finally { store.close(); await s3.close() }
})

test('no blind PUT retry; lost acknowledgment reconciliation and ambiguous failure', { timeout: 15000 }, async () => {
  const s3 = await localS3()
  const store = createS3WorkflowStore({ bucket: 'bucket', prefix: 'cas/', conditionalWrites: true,
    client: { endpoint: s3.endpoint, region: 'auto', forcePathStyle: true,
      credentials: { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' } } })
  try {
    const args = { workflowId: 'w', workflowVersion: 'v1', input: {}, now: Date.now() }
    s3.losePut()
    assert.equal((await store.createRun({ ...args, runId: 'lost' })).kind, 'created')
    assert.equal(s3.attempts.filter(a => a.method === 'PUT').length, 1)
    s3.ambiguousPut()
    await assert.rejects(store.createRun({ ...args, runId: 'ambiguous' }))
    assert.equal((await store.loadRun('ambiguous'))?.runId, 'ambiguous')
    assert.equal(s3.attempts.filter(a => a.method === 'PUT').length, 2)
    s3.conflictPut()
    await assert.rejects(store.createRun({ ...args, runId: 'conflict' }), S3StoreConflictError)
    assert.equal(s3.attempts.filter(a => a.method === 'PUT').length, 3)
  } finally { store.close(); await s3.close() }
})
