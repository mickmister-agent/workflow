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
  attempt: string
  cleanupSucceeded: boolean
  records: Array<TurnRecord>
  adminMetrics: Array<Measurement>
  totalLatencyMs: number
}
export interface QualificationResult extends Omit<
  Accounting,
  'cleanupSucceeded'
> {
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
    adminTimeoutMs?: number
    fault?: (phase: string) => void
    observe?: (value: Accounting) => void
    progress?: (action: string) => void
  },
): Promise<QualificationResult>
export function qualificationReport(
  base: Parameters<typeof runQualification>[0],
  options?: NonNullable<Parameters<typeof runQualification>[1]> & {
    capture?: import('node:fs/promises').FileHandle
  },
): Promise<
  | (QualificationResult & Accounting)
  | (Partial<Accounting> & { pass: false; message: string })
>
export function privateCapture(
  path?: string,
): Promise<import('node:fs/promises').FileHandle | undefined>
export function providerConfig(): {
  endpoint: string
  bucket: string
  prefix: string
  credentials: { accessKeyId: string; secretAccessKey: string }
}
