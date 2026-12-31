import { GetObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3'
import type { StepContext } from '@tanstack/workflow-core'

export interface Receipt { key: string; applied: number }
export interface Receiver {
  lookup(key: string): Promise<Receipt | undefined>
  apply(key: string): Promise<Receipt>
}

// Application protocol, not an engine hook. An intent never authorizes resend.
// Namespace and action semantics must remain stable for the life of this run.
export function protectedAction(client: S3Client, receiver: Receiver, healthy: () => void) {
  return async (runId: string, step: Pick<StepContext, 'id'>): Promise<Receipt> => {
    healthy()
    const key = JSON.stringify(['compat-action-v1', runId, step.id])
    const objectKey = `intents/${encodeURIComponent(key)}`
    let existing = false
    try {
      const intent = await client.send(new GetObjectCommand({ Bucket: 'bucket', Key: objectKey }))
      if (await intent.Body?.transformToString() !== key) throw new Error('Invalid durable intent')
      existing = true
    } catch (error) {
      if (!(error instanceof Error) || error.name !== 'NoSuchKey') throw error
    }
    if (!existing) {
      healthy()
      try {
        await client.send(new PutObjectCommand({ Bucket: 'bucket', Key: objectKey,
          Body: key, IfNoneMatch: '*' }))
      } catch (error) {
        // Includes ambiguous PUT: never send after an unacknowledged intent.
        throw new Error('Intent not acknowledged; reconciliation required', { cause: error })
      }
      healthy()
      return receiver.apply(key)
    }
    // A reliable positive receipt permits recovery. Absence/lookup failure does
    // not prove the old request was unapplied and can never authorize a resend.
    const receipt = await receiver.lookup(key)
    healthy()
    if (!receipt || receipt.key !== key) throw new Error('Unresolved durable intent; unsafe resend blocked')
    return receipt
  }
}

export function httpReceiver(endpoint: string): Receiver {
  async function request(key: string, method: 'GET' | 'PUT') {
    const response = await fetch(`${endpoint}/${encodeURIComponent(key)}`, { method })
    if (method === 'GET' && response.status === 404) return undefined
    if (!response.ok) throw new Error(`Receiver HTTP ${response.status}`)
    const value: unknown = await response.json()
    if (!value || typeof value !== 'object' || !('key' in value) || value.key !== key ||
        !('applied' in value) || typeof value.applied !== 'number') throw new Error('Invalid receipt')
    return { key: value.key, applied: value.applied }
  }
  return {
    lookup: key => request(key, 'GET'),
    async apply(key) {
      const receipt = await request(key, 'PUT')
      if (!receipt) throw new Error('Missing apply receipt')
      return receipt
    },
  }
}
