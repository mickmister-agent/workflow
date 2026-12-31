import { createNoopMeter } from '@opentelemetry/api'
import type { Meter, MeterProvider, MetricAttributes } from '@opentelemetry/api'
import { Readable, Transform, pipeline } from 'node:stream'
import { S3Client } from '@aws-sdk/client-s3'

export interface Metric { name: string; attributes: MetricAttributes; sum: number; count: number; min: number; max: number }
/** Bounded, allowlisted OTel API sink, not an exporter. Never retains SDK objects. */
export function recorder() {
  const values = new Map<string, Metric>()
  function add(name: string, value: number, attrs: MetricAttributes = {}) {
    if (!/^workflow\.s3\.[a-z.]+$/.test(name)) throw new Error('Unexpected metric')
    const attributes: MetricAttributes = {}
    for (const key of ['operation', 'direction', 'kind']) {
      const v = attrs[key]
      if (v !== undefined) {
        if (typeof v !== 'string' || !/^[a-z_-]{1,32}$/.test(v)) throw new Error('Unsafe metric label')
        attributes[key] = v
      }
    }
    const key = JSON.stringify([name, attributes])
    if (!values.has(key) && values.size >= 128) throw new Error('Metric bound exceeded')
    const entry = values.get(key) ?? { name, attributes, sum: 0, count: 0, min: value, max: value }
    entry.sum += value; entry.count++; entry.min = Math.min(entry.min, value); entry.max = Math.max(entry.max, value)
    values.set(key, entry)
  }
  const noop = createNoopMeter()
  const meter: Meter = {
    createGauge: noop.createGauge.bind(noop), createUpDownCounter: noop.createUpDownCounter.bind(noop),
    createObservableGauge: noop.createObservableGauge.bind(noop), createObservableCounter: noop.createObservableCounter.bind(noop),
    createObservableUpDownCounter: noop.createObservableUpDownCounter.bind(noop),
    addBatchObservableCallback: noop.addBatchObservableCallback.bind(noop), removeBatchObservableCallback: noop.removeBatchObservableCallback.bind(noop),
    createCounter: (name: string) => ({ add: (n: number, attrs?: MetricAttributes) => add(name, n, attrs) }),
    createHistogram: (name: string) => ({ record: (n: number, attrs?: MetricAttributes) => add(name, n, attrs) }),
  }
  const provider: MeterProvider = { getMeter: () => meter }
  return { provider, meter, snapshot: () => [...values.values()].map(v => ({ ...v })) }
}

/** Limits actual HTTP attempts, not logical SDK commands. No retries, even DELETE. */
export function boundedClient(config: ConstructorParameters<typeof S3Client>[0], record: ReturnType<typeof recorder>, maxAttempts: number, timeoutMs: number, admin = false) {
  const client = new S3Client({ ...config, maxAttempts: 1, followRegionRedirects: false })
  const handler = client.config.requestHandler
  const original = handler.handle.bind(handler)
  let attempts = 0
  handler.handle = async (request, options) => {
    if (++attempts > maxAttempts) throw new Error('HTTP budget exceeded')
    const signal = AbortSignal.timeout(timeoutMs)
    const external = options && 'abortSignal' in options ? options.abortSignal : undefined
    const abortSignal = external ? AbortSignal.any([external as AbortSignal, signal]) : signal
    if (!admin) return original(request, { ...options, abortSignal })
    const operation = request.method === 'DELETE' ? 'delete' : request.method === 'PUT' ? 'put' : 'list'
    const attrs = { operation }
    const add = (name: string, n: number, extra = {}) => record.meter.createCounter(name).add(n, { ...attrs, ...extra })
    add('workflow.s3.request.attempts', 1)
    if (request.body) add('workflow.s3.request.bytes', Buffer.byteLength(request.body), { direction: 'sent' })
    const start = performance.now(); let failed = false; let finished = false
    const fail = (kind: string) => { if (!failed) { failed = true; add('workflow.s3.request.errors', 1, { kind }) } }
    const finish = () => { if (!finished) { finished = true; record.meter.createHistogram('workflow.s3.request.duration').record(performance.now() - start, attrs) } }
    try {
      const result = await original(request, { ...options, abortSignal })
      if (result.response.statusCode >= 400) fail('http')
      const body = result.response.body
      if (body instanceof Readable) {
        const counted = new Transform({ transform(chunk: Buffer, _enc, cb) { add('workflow.s3.request.bytes', chunk.length, { direction: 'received' }); cb(null, chunk) } })
        result.response.body = counted
        pipeline(body, counted, error => { if (error) fail('transport'); finish() })
      } else { if (body) add('workflow.s3.request.bytes', Buffer.byteLength(body), { direction: 'received' }); finish() }
      return result
    } catch (error) { fail('transport'); finish(); throw error }
  }
  return client
}
