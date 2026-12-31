import { S3Client } from '@aws-sdk/client-s3'
import { createS3WorkflowStore, claimSingleRun } from '@candidate/workflow-store-s3'
import { createWorkflow } from '@tanstack/workflow-core'
import { pausedAction, pausedWorkflow } from './paused-action.js'
import { httpReceiver } from './protected-action.js'

const [endpoint, mode, receiverEndpoint] = process.argv.slice(2)
const clientOptions = { endpoint, region: 'auto', forcePathStyle: true,
  credentials: { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' } }
const store = createS3WorkflowStore({ bucket: 'bucket', prefix: 'test/', conditionalWrites: true, client: clientOptions })
const runId = mode === 'paused' ? 'paused-run' : mode === 'approval' ? 'approval-run' : 'reply-run'
const client = new S3Client({ ...clientOptions, maxAttempts: 1 })
const worker = await claimSingleRun(store, { runId, owner: `child-${process.pid}`, leaseMs: 60000 })
const workflow = mode === 'paused'
  ? pausedWorkflow(pausedAction(client, httpReceiver(receiverEndpoint)), () => {})
  : mode === 'approval'
    ? createWorkflow({ id: 'approval', version: 'v1' }).handler(ctx => ctx.approve({ title: 'Approve?', id: 'approve' }))
    : createWorkflow({ id: 'reply', version: 'v1' }).handler(ctx => ctx.waitForEvent('answer', { id: 'answer' }))
const result = await worker.drive(workflow)
if (process.send) await new Promise<void>((resolve, reject) => process.send!({ status: result?.status }, (error: Error | null) => error ? reject(error) : resolve()))
client.destroy()
store.close()
// Parent kills the independently compiled worker after observing durable result.
setInterval(() => {}, 1000)
