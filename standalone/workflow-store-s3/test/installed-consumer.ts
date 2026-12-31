import { createS3WorkflowStore, claimSingleRun } from '@candidate/workflow-store-s3'
import type { S3WorkflowStore } from '@candidate/workflow-store-s3'
import type { WorkflowExecutionStore } from '@tanstack/workflow-runtime'
import { createWorkflow } from '@tanstack/workflow-core'
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import { realpath } from 'node:fs/promises'

// This fixture is also copied OUTSIDE the monorepo by consumer.sh and compiled
// using only the installed package's declarations and published official types.
const make: (endpoint: string) => S3WorkflowStore = endpoint => createS3WorkflowStore({
  bucket: 'bucket', prefix: 'consumer/', conditionalWrites: true,
  client: { endpoint, region: 'auto', forcePathStyle: true,
    credentials: { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' } },
})
const store: WorkflowExecutionStore = make('http://127.0.0.1:1')
assert.equal(typeof store.createRun, 'function')
const workflow = createWorkflow({ id: 'consumer', version: 'v1' }).handler(ctx => ctx.step('typed', () => 42))
assert.equal(workflow.id, 'consumer')
assert.equal(typeof claimSingleRun, 'function')
// Type-check the additive renewal/cancellation API using installed declarations.
async function renewalConsumer(store: S3WorkflowStore) {
  const worker = await claimSingleRun(store, { runId: 'typed', owner: 'host', leaseMs: 60000,
    autoRenew: { intervalMs: 10000 } })
  const signal: AbortSignal = worker.signal
  await worker.protect(async cooperative => { assert.equal(cooperative, signal); return 42 })
  await worker.release()
}
void renewalConsumer // No service access in this declaration smoke test.
const require = createRequire(import.meta.url)
for (const [name, version] of [['workflow-core', '0.0.5'], ['workflow-runtime', '0.0.4']]) {
  assert.match(await realpath(require.resolve(`@tanstack/${name}`)), new RegExp(`node_modules/\\.pnpm/@tanstack\\+${name}@${version}(?:_|/)`))
}
console.log('Installed compiled consumer: official versions and public declarations OK')
