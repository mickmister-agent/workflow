import { GetObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3'
import { createWorkflow } from '@tanstack/workflow-core'
import type { StepContext } from '@tanstack/workflow-core'
import type { Receiver, Receipt } from './protected-action.ts'

export type ActionStatus = { status: 'unresolved'; key: string } | { status: 'resolved'; key: string; receipt: Receipt }

// Per-drive application gate. The immutable intent, not this heap variable,
// prohibits resend on replay. The workflow structure below gates later steps.
export function pausedAction(client: S3Client, receiver: Receiver) {
  let pending: string | undefined
  function positive(key: string, receipt: Receipt | undefined): ActionStatus {
    if (!receipt || receipt.key !== key || receipt.applied !== 1) return { status: 'unresolved', key }
    pending = undefined
    return { status: 'resolved', key, receipt }
  }
  return {
    async begin(runId: string, step: Pick<StepContext, 'id'>): Promise<ActionStatus> {
      if (pending) throw new Error('Unresolved action prohibits subsequent protected action')
      const key = JSON.stringify(['compat-paused-v1', runId, step.id])
      pending = key
      const objectKey = `paused-intents/${encodeURIComponent(key)}`
      let existing = false
      try {
        const intent = await client.send(new GetObjectCommand({ Bucket: 'bucket', Key: objectKey }))
        if (await intent.Body?.transformToString() !== key) return { status: 'unresolved', key }
        existing = true
      } catch (error) {
        if (!(error instanceof Error) || error.name !== 'NoSuchKey') return { status: 'unresolved', key }
      }
      if (!existing) {
        try {
          await client.send(new PutObjectCommand({ Bucket: 'bucket', Key: objectKey, Body: key, IfNoneMatch: '*' }))
        } catch { return { status: 'unresolved', key } }
        try { return positive(key, await receiver.apply(key)) }
        catch { return { status: 'unresolved', key } }
      }
      try { return positive(key, await receiver.lookup(key)) }
      catch { return { status: 'unresolved', key } }
    },
    quarantine(key: string) { pending = key },
    async lookup(key: string): Promise<ActionStatus> {
      pending = key
      try { return positive(key, await receiver.lookup(key)) }
      catch { return { status: 'unresolved', key } }
    },
  }
}

export function pausedWorkflow(action: ReturnType<typeof pausedAction>, blocked: () => void) {
  return createWorkflow({ id: 'paused-action', version: 'v1' }).handler(async ctx => {
    const initial = await ctx.step('external-effect', step => action.begin(ctx.runId, step))
    if (initial.status === 'resolved') return initial.receipt
    // Even when initial is replayed (so its callback is skipped), lookup restores
    // the per-drive gate. Never resend. Persist each validation separately so
    // replay follows the same sequence of wait IDs, regardless of later state.
    for (let round = 0; ; round++) {
      const checked = await ctx.step(`receipt-${round}`, () => action.lookup(initial.key))
      if (checked.status === 'resolved') {
        return ctx.step('subsequent-authorized', () => checked.receipt)
      }
      // Deliberate misuse probe: an unresolved action blocks even a direct call.
      // Restore the gate on replay too (no remote request or external effect).
      action.quarantine(initial.key)
      let denied = false
      try { await action.begin(ctx.runId, { id: 'subsequent' }) }
      catch { denied = true; blocked() }
      if (!denied) throw new Error('Subsequent action unexpectedly authorized')
      // A signal is merely a wake hint. Ignore every field of its payload.
      await ctx.waitForEvent('receipt-available', { id: `receipt-wake-${round}` })
    }
  })
}
