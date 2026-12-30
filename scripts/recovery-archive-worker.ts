// Executed only inside the isolated installed-archive consumer.
import assert from 'node:assert/strict'
import { readFileSync, realpathSync } from 'node:fs'
import { createRequire } from 'node:module'
import { fileURLToPath } from 'node:url'
import { createWorkflow, LogConflictError } from '@tanstack/workflow-core'
import { defineWorkflowRuntime } from '@tanstack/workflow-runtime'
import { createS3WorkflowStore } from '@tanstack/workflow-store-s3'
import { localS3 } from './transport.ts'

const versions = JSON.parse(readFileSync(new URL('./versions.json', import.meta.url), 'utf8')) as Record<string, string>
const consumer = realpathSync(process.cwd())
for (const [name, version] of Object.entries(versions)) {
  const entry = realpathSync(fileURLToPath(import.meta.resolve(`@tanstack/${name}`)))
  assert(entry.startsWith(consumer + '/node_modules/'))
  assert(entry.endsWith('/dist/index.js'))
  const pkgPath = fileURLToPath(import.meta.resolve(`@tanstack/${name}/package.json`))
  const pkg = JSON.parse(readFileSync(pkgPath, 'utf8'))
  assert.equal(pkg.version, version)
  const localRequire = createRequire(pkgPath)
  // CJS and declarations must also be in the installed archive.
  assert(localRequire.resolve(`@tanstack/${name}`).endsWith('/dist/index.cjs'))
  assert.equal(typeof localRequire(`@tanstack/${name}`), 'object')
  for (const [dependency, expected] of Object.entries(versions)) {
    const logical = `@tanstack/${dependency}`
    if (!pkg.dependencies?.[logical]) continue
    assert.equal(pkg.dependencies[logical], expected)
    assert.equal(realpathSync(localRequire.resolve(`${logical}/package.json`)),
      realpathSync(fileURLToPath(import.meta.resolve(`${logical}/package.json`))))
  }
}
const transport = await localS3()
const fresh = () => createS3WorkflowStore({
  bucket: 'bucket', prefix: 'release/', conditionalWrites: true,
  client: { endpoint: transport.endpoint, region: 'auto', forcePathStyle: true,
    credentials: { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' } },
})
try {
  // The real SDK signs requests to loopback only. No credential/provider lookup.
  let calls = 0
  const workflow = createWorkflow({ id: 'archive', version: 'v1' }).handler(async ctx => {
    const original = await ctx.step('original', () => { calls++; return { retained: true } })
    const answer = await ctx.waitForEvent('answer')
    return { original, answer }
  })
  const runtime = () => defineWorkflowRuntime({ store: fresh(), telemetry: false,
    workflows: { archive: { load: async () => workflow } } })
  assert.equal((await runtime().startRun({ workflowId: 'archive', runId: 'archive', input: {} })).kind, 'paused')
  const before = await fresh().readEvents({ runId: 'archive' })
  const signal = { signalId: 'answer-1', name: 'answer', payload: { answer: 42 }, meta: { source: 'archive-fixture' } }
  transport.losePut() // Committed admission; SDK observes lost ACK and reconciles once.
  assert.equal((await fresh().deliverSignal({ runId: 'archive', delivery: signal, now: Date.now() })).kind, 'delivered')
  assert(await fresh().loadPendingDelivery('archive'))
  await runtime().sweep({ maxRecoveredRuns: 1, maxTimers: 0, maxScheduledRuns: 0 })
  const run = await fresh().loadRun('archive')
  assert.equal(run?.status, 'finished')
  assert.deepEqual(run.output, { original: { retained: true }, answer: signal.payload })
  assert.equal(calls, 1)
  const events = await fresh().readEvents({ runId: 'archive' })
  assert.deepEqual(events.slice(0, before.length), before)
  assert.equal(events.filter(e => e.eventType === 'SIGNAL_RESOLVED').length, 1)
  assert.equal(events.filter(e => e.eventType === 'STEP_FINISHED').length, 1)
  assert.equal(await fresh().loadPendingDelivery('archive'), undefined)
  assert.equal((await fresh().deliverSignal({ runId: 'archive', delivery: signal, now: Date.now() })).kind, 'duplicate')
  // An actual adapter conflict must share the consumer core's class identity.
  await assert.rejects(fresh().appendEvents({ runId: 'unclaimed-conflict', expectedNextIndex: -1, events: [] }), LogConflictError)
  console.log('Four compiled archives: ESM/CJS, exact versions, single nested closure; loopback S3 lost-ACK admission/replay/duplicate passed.')
} finally {
  await transport.close()
}
