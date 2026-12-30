import type { S3Client } from '@aws-sdk/client-s3'
import type { Measurement } from './run.mjs'

export interface Recorder {
  provider: {
    getMeter(): {
      createCounter(name: string): {
        add(value: number, attributes?: Record<string, string>): void
      }
      createHistogram(name: string): {
        record(value: number, attributes?: Record<string, string>): void
      }
    }
  }
  snapshot(): Array<Measurement>
}
export function recorder(): Recorder
export function instrumentAdmin(client: S3Client, record: Recorder): void
