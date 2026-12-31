import type { ApprovalResult, SignalDelivery } from '@tanstack/workflow-core'
import type { WorkflowExecution as NativeExecution, WorkflowExecutionStore as NativeStore, WorkflowLease as NativeLease } from '@tanstack/workflow-runtime'

/** Adapter-owned extensions; these are NOT exports of the official runtime. */
export interface RunWriteFence { owner: string; generation: number }
export type PendingRunDelivery =
  | { signalDelivery: SignalDelivery; approval?: never }
  | { approval: ApprovalResult; signalDelivery?: never }
export interface WorkflowLease extends NativeLease { generation?: number }
export interface WorkflowExecution extends NativeExecution { lease?: WorkflowLease }
export type ClaimRunResult =
  | { kind: 'claimed'; run: WorkflowExecution }
  | { kind: 'not-found' }
  | { kind: 'not-claimable'; run: WorkflowExecution }
export type CreateRunResult =
  | { kind: 'created'; run: WorkflowExecution }
  | { kind: 'existing'; run: WorkflowExecution }
export type DeliverSignalResult =
  | { kind: 'delivered' | 'duplicate' | 'not-waiting'; run: WorkflowExecution }
  | { kind: 'not-found' }
type Args<K extends keyof NativeStore> = NativeStore[K] extends (args: infer A) => unknown ? A : never
export interface S3WorkflowStore extends Omit<NativeStore,
  'saveRunState' | 'appendEvents' | 'scheduleTimer' | 'heartbeatRunLease' | 'releaseRunLease' | 'claimRun' | 'loadRun' | 'createRun'> {
  saveRunState(args: Args<'saveRunState'> & { fence?: RunWriteFence }): ReturnType<NativeStore['saveRunState']>
  appendEvents(args: Args<'appendEvents'> & { fence?: RunWriteFence }): ReturnType<NativeStore['appendEvents']>
  scheduleTimer(args: Args<'scheduleTimer'> & { fence?: RunWriteFence }): ReturnType<NativeStore['scheduleTimer']>
  heartbeatRunLease(args: Args<'heartbeatRunLease'> & { leaseGeneration?: number }): Promise<void>
  releaseRunLease(args: Args<'releaseRunLease'> & { leaseGeneration?: number }): Promise<void>
  claimRun(args: Args<'claimRun'>): Promise<ClaimRunResult>
  createRun(args: Args<'createRun'>): Promise<CreateRunResult>
  loadRun(id: string): Promise<WorkflowExecution | undefined>
  loadPendingDelivery(id: string): Promise<PendingRunDelivery | undefined>
  close(): void
}
