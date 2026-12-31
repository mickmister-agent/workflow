import type { Metric } from './metrics.js'
export interface Config {
  endpoint: string; bucket: string; prefix: string
  credentials: { accessKeyId: string; secretAccessKey: string; sessionToken?: string }
}
export const LIMITS = { childAttempts: 180, adminAttempts: 100, turns: 45, timeoutMs: 10000, childMs: 90000, totalMs: 600000, cleanupKeys: 32, cleanupPages: 32, scanObjects: 16 } as const
export interface Command { config: Config; action: string; runId: string; mode?: string; value?: unknown }
export interface Message { kind: 'done' | 'ready' | 'failed' | 'claim-denied'; metrics: Metric[]; value?: unknown }
