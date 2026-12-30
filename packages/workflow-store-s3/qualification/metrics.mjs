import { Readable, Transform, pipeline } from 'node:stream'

// Compact, bounded counters only: never retain request URLs, keys, headers or errors.
export function recorder() {
  const values = new Map()
  return {
    provider: {
      getMeter: () => ({
        createCounter: (name) => ({ add: (n, attrs) => add(name, n, attrs) }),
        createHistogram: (name) => ({
          record: (n, attrs) => add(name, n, attrs),
        }),
      }),
    },
    snapshot: () => [...values.values()].map((v) => ({ ...v })),
  }
  function add(name, value, attributes = {}) {
    const key = JSON.stringify([name, attributes])
    const entry = values.get(key) ?? { name, attributes, sum: 0, count: 0 }
    entry.sum += value
    entry.count++
    values.set(key, entry)
  }
}

// Admin requests (namespace reservation/cleanup) do not pass through the adapter.
// Count their actual HTTP attempts and entity bytes too, with SDK retries disabled.
export function instrumentAdmin(client, record) {
  const meter = record.provider.getMeter()
  const add = (name, n, attributes) =>
    meter.createCounter(name).add(n, attributes)
  const handler = client.config.requestHandler
  const handle = handler.handle.bind(handler)
  handler.handle = async (req, options) => {
    const operation =
      req.method === 'DELETE' ? 'delete' : req.method === 'PUT' ? 'put' : 'list'
    const attrs = { operation }
    add('workflow.s3.request.attempts', 1, attrs)
    if (req.body)
      add('workflow.s3.request.bytes', Buffer.byteLength(req.body), {
        ...attrs,
        direction: 'sent',
      })
    const start = performance.now()
    let failed = false
    let finished = false
    const fail = (kind) => {
      if (failed) return
      failed = true
      add('workflow.s3.request.errors', 1, { ...attrs, kind })
    }
    const finish = () => {
      if (finished) return
      finished = true
      add('workflow.s3.request.duration', performance.now() - start, attrs)
    }
    try {
      const response = await handle(req, options)
      if (response.response.statusCode >= 400) fail('http')
      const body = response.response.body
      if (body instanceof Readable) {
        const counted = new Transform({
          transform(chunk, _encoding, callback) {
            add('workflow.s3.request.bytes', chunk.length, {
              ...attrs,
              direction: 'received',
            })
            callback(null, chunk)
          },
        })
        // pipe() alone leaves the SDK waiting forever when the source aborts.
        // pipeline forwards failure and destroys both sides, including when the
        // SDK stops consuming. Count the attempt only once if HTTP already failed.
        response.response.body = counted
        pipeline(body, counted, (error) => {
          if (error) fail('transport')
          finish()
        })
      } else {
        if (body)
          add('workflow.s3.request.bytes', Buffer.byteLength(body), {
            ...attrs,
            direction: 'received',
          })
        finish()
      }
      return response
    } catch (error) {
      fail('transport')
      finish()
      throw error
    }
  }
}
