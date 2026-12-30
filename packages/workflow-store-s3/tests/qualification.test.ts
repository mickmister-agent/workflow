import { expect, it } from 'vitest'
import { localS3 } from './transport'

it.each([false, true])(
  'qualifies native child processes, exact answers, crash/takeover, timer and isolated cleanup locally (faults=%s)',
  async (injectFaults) => {
    // The same maintained JS entrypoints used by the opt-in provider command.
    const { runQualification } = await import('../qualification/run.mjs')
    const transport = await localS3()
    transport.objects.set('qualification/local/another-attempt/keep', {
      body: 'untouched',
      etag: '"keep"',
    })
    let accounting:
      | {
          records: Array<{ metrics: Array<{ name: string; sum: number }> }>
          adminMetrics: Array<{ name: string; sum: number }>
        }
      | undefined
    try {
      const result = await runQualification(
        {
          endpoint: transport.endpoint,
          bucket: 'bucket',
          prefix: 'qualification/local/',
          credentials: {
            accessKeyId: 'LOCAL_ONLY',
            secretAccessKey: 'LOCAL_ONLY',
          },
        },
        {
          progress: (action: string) => console.log(`local phase: ${action}`),
          fault: injectFaults
            ? (phase: string) => {
                if (phase === 'admission') transport.losePut()
                else transport.interruptResolution()
              }
            : undefined,
          observe: (value: typeof accounting) => {
            accounting = value
          },
        },
      )
      expect(result.pass).toBe(true)
      expect(result.mode).toBe(injectFaults ? 'controlled-local' : 'provider')
      expect(transport.attempts.filter((a) => a.status === 503)).toHaveLength(
        injectFaults ? 2 : 0,
      )
      expect(transport.attempts.filter((a) => a.status === 0)).toHaveLength(
        injectFaults ? 2 : 0,
      )
      expect([...transport.objects.keys()]).toEqual([
        'qualification/local/another-attempt/keep',
      ])
      const measurements = [
        ...accounting!.adminMetrics,
        ...accounting!.records.flatMap((r) => r.metrics),
      ]
      const sum = (name: string) =>
        measurements
          .filter((m) => m.name === name)
          .reduce((n, m) => n + m.sum, 0)
      expect(sum('workflow.s3.request.attempts')).toBe(
        transport.attempts.length,
      )
      expect(sum('workflow.s3.request.bytes')).toBe(
        transport.attempts.reduce((n, a) => n + a.bytes + a.receivedBytes, 0),
      )
      expect(sum('workflow.s3.request.errors')).toBe(
        transport.attempts.filter((a) => a.status >= 400 || a.status === 0)
          .length,
      )
      expect(
        result.records
          .filter((r: { action: string }) => r.action === 'sweep')
          .every((r) => (r.latencyMs ?? 0) > 0),
      ).toBe(true)
      console.log(
        JSON.stringify({
          qualification: injectFaults ? 'local-faults' : 'local-provider-path',
          attempts: transport.attempts.length,
          bytes: sum('workflow.s3.request.bytes'),
          errors: sum('workflow.s3.request.errors'),
          totalLatencyMs: result.totalLatencyMs,
        }),
      )
    } finally {
      await transport.close()
    }
  },
  240000,
)
