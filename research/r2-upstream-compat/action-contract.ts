// Compile-only integration proof. No fork adapter or structural bridge is in
// this graph; no cast substitutes for an official contract.
import { createWorkflow } from '@tanstack/workflow-core'
import { defineWorkflowRuntime, type WorkflowExecutionStore } from '@tanstack/workflow-runtime'
import { S3Client } from '@aws-sdk/client-s3'
import { protectedAction, type Receiver } from './protected-action.ts'

export function typedIntegration(store: WorkflowExecutionStore, client: S3Client,
  receiver: Receiver, healthy: () => void) {
  const action = protectedAction(client, receiver, healthy)
  const workflow = createWorkflow({ id: 'external', version: 'v1' }).handler(ctx =>
    ctx.step('external-effect', step => action('external', step)))
  return defineWorkflowRuntime({ store, telemetry: false,
    workflows: { external: { load: async () => workflow } } })
}
