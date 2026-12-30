import { createServer } from 'node:http'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ListObjectsV2Command, S3Client } from '@aws-sdk/client-s3'
import { expect, it } from 'vitest'
import { privateCapture, qualificationReport } from '../qualification/run.mjs'
import { localS3 } from './transport'

const credentials = { accessKeyId: 'LOCAL_ONLY', secretAccessKey: 'LOCAL_ONLY' }

it.each([200, 503])(
  'rejects truncated HTTP %s bodies with the real SDK and counts the failed attempt once',
  async (status) => {
    const { recorder, instrumentAdmin } =
      await import('../qualification/metrics.mjs')
    let attempts = 0
    const partial = '<ListBucketResult>'
    const server = createServer((_req, res) => {
      attempts++
      res.writeHead(status, {
        'Content-Type': 'application/xml',
        'Content-Length': '999',
      })
      res.write(partial)
      setTimeout(() => res.destroy(), 30)
    })
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r))
    const address = server.address() as { port: number }
    const client = new S3Client({
      endpoint: `http://127.0.0.1:${address.port}`,
      region: 'auto',
      forcePathStyle: true,
      maxAttempts: 1,
      credentials,
    })
    const record = recorder()
    instrumentAdmin(client, record)
    try {
      // This deadline is a safety net, not the expected rejection mechanism.
      const start = performance.now()
      await expect(
        client.send(new ListObjectsV2Command({ Bucket: 'bucket' }), {
          abortSignal: AbortSignal.timeout(2000),
        }),
      ).rejects.toThrow()
      expect(performance.now() - start).toBeLessThan(1500)
      const sum = (name: string) =>
        record
          .snapshot()
          .filter((m: { name: string }) => m.name === name)
          .reduce((n: number, m: { sum: number }) => n + m.sum, 0)
      expect(attempts).toBe(1)
      expect(sum('workflow.s3.request.attempts')).toBe(1)
      expect(sum('workflow.s3.request.bytes')).toBe(Buffer.byteLength(partial))
      expect(sum('workflow.s3.request.errors')).toBe(1)
      expect(
        record
          .snapshot()
          .find(
            (m: { name: string }) => m.name === 'workflow.s3.request.errors',
          )?.attributes.kind,
      ).toBe(status === 200 ? 'transport' : 'http')
    } finally {
      client.destroy()
      server.closeAllConnections()
      await new Promise<void>((r) => server.close(() => r()))
    }
  },
)

it('bounds an admin request stalled after headers and emits a sanitized failed capture', async () => {
  let attempts = 0
  const server = createServer((_req, res) => {
    attempts++
    res.writeHead(200, { 'Content-Length': '999' })
    res.flushHeaders() // Never completes; the admin deadline must abort the body.
  })
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r))
  const dir = await mkdtemp(join(tmpdir(), 's3-admin-deadline-'))
  const capture = await privateCapture(join(dir, 'failed.json'))
  try {
    const start = performance.now()
    const result = await qualificationReport(
      {
        endpoint: `http://127.0.0.1:${(server.address() as { port: number }).port}`,
        bucket: 'private-bucket',
        prefix: 'qualification/local/',
        credentials,
      },
      { capture, adminTimeoutMs: 100 },
    )
    expect(performance.now() - start).toBeLessThan(2000)
    expect(result.pass).toBe(false)
    expect(attempts).toBe(1) // No blind retry of the reservation PUT.
    expect(result.records).toEqual([])
    expect(
      result.adminMetrics?.find((m) => m.name === 'workflow.s3.request.errors')
        ?.sum,
    ).toBe(1)
    expect(
      JSON.parse(await readFile(join(dir, 'failed.json'), 'utf8')),
    ).toEqual(result)
  } finally {
    await capture?.close()
    server.closeAllConnections()
    await new Promise<void>((r) => server.close(() => r()))
    await rm(dir, { recursive: true })
  }
})

it('finalizes the whole-run failed report/capture when cleanup LIST truncates without deleting anything', async () => {
  const transport = await localS3()
  transport.objects.set('qualification/local/another-attempt/keep', {
    body: 'untouched',
    etag: '"keep"',
  })
  const dir = await mkdtemp(join(tmpdir(), 's3-cleanup-failure-'))
  const path = join(dir, 'failed.json')
  const capture = await privateCapture(path)
  let observed = false
  try {
    const result = await qualificationReport(
      {
        endpoint: transport.endpoint,
        bucket: 'bucket',
        prefix: 'qualification/local/',
        credentials,
      },
      {
        capture,
        // The native run fails after durable pause/inspection; cleanup then fails
        // independently. Neither error may suppress final accounting or capture.
        fault: () => {
          throw new Error('SENSITIVE_FAULT_DATA')
        },
        progress: (action) => {
          if (action === 'cleanup') transport.truncateList()
        },
        observe: () => {
          observed = true
        },
      },
    )
    expect(result.pass).toBe(false)
    expect(result.cleanupSucceeded).toBe(false)
    expect(observed).toBe(true)
    expect(result.records?.map((r) => r.action)).toEqual(['start', 'inspect'])
    expect(transport.attempts.filter((a) => a.method === 'DELETE')).toEqual([])
    expect(
      transport.objects.get('qualification/local/another-attempt/keep')?.body,
    ).toBe('untouched')
    expect(transport.objects.size).toBeGreaterThan(1) // Owned keys remain for reconciliation.
    const metrics = [
      ...result.adminMetrics!,
      ...result.records!.flatMap((r) => r.metrics),
    ]
    const sum = (name: string) =>
      metrics.filter((m) => m.name === name).reduce((n, m) => n + m.sum, 0)
    expect(sum('workflow.s3.request.attempts')).toBe(transport.attempts.length)
    expect(sum('workflow.s3.request.bytes')).toBe(
      transport.attempts.reduce((n, a) => n + a.bytes + a.receivedBytes, 0),
    )
    expect(sum('workflow.s3.request.errors')).toBe(
      transport.attempts.filter((a) => a.status >= 400 || a.status === 0)
        .length + 1,
    ) // Existing native 404s plus the truncated HTTP200 cleanup response.
    expect(
      result.adminMetrics?.find((m) => m.name === 'workflow.s3.request.errors')
        ?.sum,
    ).toBe(1)
    const text = await readFile(path, 'utf8')
    expect(JSON.parse(text)).toEqual(result)
    for (const secret of [
      'LOCAL_ONLY',
      'SENSITIVE_FAULT_DATA',
      transport.endpoint,
      'another-attempt',
      'untouched',
    ])
      expect(text).not.toContain(secret)
  } finally {
    await capture?.close()
    await transport.close()
    await rm(dir, { recursive: true })
  }
}, 30000)
