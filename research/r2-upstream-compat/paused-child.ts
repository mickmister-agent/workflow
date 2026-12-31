import { S3Client } from '@aws-sdk/client-s3'
import { runWorkflow } from '@tanstack/workflow-core'
import type { SignalDelivery } from '@tanstack/workflow-core'
import { nativeStore } from './native-store.ts'
import { httpReceiver } from './protected-action.ts'
import { pausedAction, pausedWorkflow } from './paused-action.ts'

const [endpoint, receiverEndpoint, mode, target, signalId] = process.argv.slice(2)
const client = new S3Client({ endpoint, region: 'auto', forcePathStyle: true, maxAttempts: 1,
  credentials: { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' } })
// Storage interruption is an explicit process boundary in this experiment. Do
// not let core misclassify failed persistence as a handler error. No wrapper,
// private API, or exception-suppression dependency in the official engine.
const store = nativeStore(client, () => { process.kill(process.pid, 'SIGKILL'); throw new Error('unreachable') })
let blocked = 0
const workflow = pausedWorkflow(pausedAction(client, httpReceiver(receiverEndpoint)), () => { blocked++ })
const delivery: SignalDelivery | undefined = mode === 'wake' ? {
  name: 'receipt-available', stepId: target, signalId, payload: { key: 'forged', applied: 1 },
} : undefined
for await (const _ of runWorkflow({ workflow, runStore: store, runId: 'original-run', telemetry: false,
  ...(mode === 'first' ? { input: { original: true } } : delivery ? { signalDelivery: delivery } : { recover: true }) })) { /* drain */ }
const report = { state: await store.getRunState('original-run'), events: await store.getEvents('original-run'), blocked }
if (process.send) await new Promise<void>((resolve, reject) => process.send!(report, (error: Error | null) => error ? reject(error) : resolve()))
client.destroy()
process.kill(process.pid, 'SIGKILL')
