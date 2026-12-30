export interface Measurement {
  name: string
  attributes: Record<string, string>
  sum: number
  count: number
}
export interface TurnRecord {
  action: string
  metrics: Array<Measurement>
  latencyMs?: number
}
export interface Accounting {
  records: Array<TurnRecord>
  adminMetrics: Array<Measurement>
  totalLatencyMs: number
}
export interface QualificationResult extends Accounting {
  pass: true
  attempt: string
  mode: 'controlled-local' | 'provider'
  limits: Array<string>
}
export function runQualification(
  base: {
    endpoint: string
    bucket: string
    prefix: string
    credentials: { accessKeyId: string; secretAccessKey: string }
  },
  options?: {
    fault?: (phase: string) => void
    observe?: (value: Accounting) => void
    progress?: (action: string) => void
  },
): Promise<QualificationResult>
export function privateCapture(
  path?: string,
): Promise<import('node:fs/promises').FileHandle | undefined>
export function providerConfig(): {
  endpoint: string
  bucket: string
  prefix: string
  credentials: { accessKeyId: string; secretAccessKey: string }
}
