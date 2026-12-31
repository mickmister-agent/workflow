import assert from 'node:assert/strict'
import { createS3WorkflowStore } from './adapter.ts'
const [endpoint, runId, encoded] = process.argv.slice(2)
const envelope = JSON.parse(encoded)
const store = createS3WorkflowStore({ bucket: 'bucket', prefix: 'compat/', conditionalWrites: true,
  writeIntervalMs: 1000, client: { endpoint, region: 'auto', forcePathStyle: true,
    credentials: { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' } } })
const result = envelope.signalDelivery
  ? await store.deliverSignal({ runId, delivery: envelope.signalDelivery, now: Date.now() })
  : await store.deliverApproval({ runId, approval: envelope.approval, now: Date.now() })
assert.equal(result.kind, 'delivered')
assert.deepEqual(await store.loadPendingDelivery(runId), envelope)
process.kill(process.pid, 'SIGKILL')
