import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'

/** Controlled S3 HTTP transport; requests still pass through the real SDK serializer/signer. */
export async function localS3() {
  const objects = new Map<string, { body: string; etag: string }>()
  const attempts: Array<{
    method: string
    key: string
    bytes: number
    status: number
    receivedBytes: number
    at: number
  }> = []
  let serial = 0
  let heldPut: { entered: () => void; wait: Promise<void> } | undefined
  let truncateNextList = false
  let listFault: 'escape' | 'repeat' | 'overflow' | undefined
  let failDelete = false
  let loseNextPut = false
  let throttleNextPut = false
  let conflictNextPut = false
  let failNextGet = false
  let ambiguousNextPut = false
  let interruptResolution = false
  let holdGets = 0
  let firstPut: 'checkpoint' | 'heartbeat' | undefined
  let resumeLosingPut: (() => void) | undefined
  const putWaiters: Array<{ checkpoint: boolean; resume: () => void }> = []
  const held: Array<() => void> = []
  const xml = (text: string) =>
    text
      .replaceAll('&', '&amp;')
      .replaceAll('<', '&lt;')
      .replaceAll('"', '&quot;')
  const server = createServer(async (req, res) => {
    const url = new URL(req.url!, 'http://local')
    const key = decodeURIComponent(url.pathname.replace(/^\/bucket\//, ''))
    let body = ''
    for await (const chunk of req) body += String(chunk)
    const record = {
      method: req.method!,
      key,
      bytes: Buffer.byteLength(body),
      status: 200,
      receivedBytes: 0,
      at: Date.now(),
    }
    attempts.push(record)
    const end = (text = '') => {
      record.receivedBytes += Buffer.byteLength(text)
      res.end(text)
    }
    function error(status: number, code: string) {
      record.status = status
      res.writeHead(status, { 'content-type': 'application/xml' })
      end(`<Error><Code>${code}</Code></Error>`)
    }
    if (url.searchParams.get('list-type') === '2') {
      if (truncateNextList) {
        truncateNextList = false
        res.writeHead(200, {
          'content-type': 'application/xml',
          'content-length': '999',
        })
        const partial = '<ListBucketResult>'
        record.receivedBytes += Buffer.byteLength(partial)
        res.write(partial)
        setTimeout(() => res.destroy(), 30)
        return
      }
      const prefix = url.searchParams.get('prefix') ?? ''
      if (listFault) {
        res.setHeader('content-type', 'application/xml')
        const keys = listFault === 'escape' ? ['outside/keep'] : listFault === 'overflow' ? Array.from({ length: 33 }, (_, i) => `${prefix}${i}`) : []
        end(`<ListBucketResult><IsTruncated>${listFault === 'repeat'}</IsTruncated>${listFault === 'repeat' ? '<NextContinuationToken>same</NextContinuationToken>' : ''}${keys.map(k => `<Contents><Key>${xml(k)}</Key></Contents>`).join('')}</ListBucketResult>`)
        return
      }
      const all = [...objects.keys()].filter((k) => k.startsWith(prefix)).sort()
      const start = Number(url.searchParams.get('continuation-token') ?? 0)
      const max = Math.min(2, Number(url.searchParams.get('max-keys') ?? 1000))
      const page = all.slice(start, start + max)
      const next = start + page.length
      const truncated = next < all.length
      res.setHeader('content-type', 'application/xml')
      end(
        `<ListBucketResult><IsTruncated>${truncated}</IsTruncated>${truncated ? `<NextContinuationToken>${next}</NextContinuationToken>` : ''}${page.map((k) => `<Contents><Key>${xml(k)}</Key><Size>${Buffer.byteLength(objects.get(k)!.body)}</Size></Contents>`).join('')}</ListBucketResult>`,
      )
    } else if (req.method === 'GET') {
      if (failNextGet) {
        failNextGet = false
        return error(503, 'SlowDown')
      }
      const object = objects.get(key)
      const respond = () => {
        if (!object) return error(404, 'NoSuchKey')
        res.setHeader('etag', object.etag)
        res.setHeader('content-length', Buffer.byteLength(object.body))
        end(object.body)
      }
      if (holdGets > 0) {
        held.push(respond)
        holdGets--
        if (holdGets === 0) held.splice(0).forEach((f) => f())
      } else respond()
    } else if (req.method === 'PUT') {
      if (heldPut) {
        const gate = heldPut
        heldPut = undefined
        gate.entered()
        await gate.wait
      }
      if (firstPut) {
        await new Promise<void>((resume) => {
          putWaiters.push({
            checkpoint: body.includes('STEP_FINISHED'),
            resume,
          })
          if (putWaiters.length === 2) {
            const checkpointFirst = firstPut === 'checkpoint'
            firstPut = undefined
            putWaiters.sort(
              (a, b) =>
                Number(b.checkpoint === checkpointFirst) -
                Number(a.checkpoint === checkpointFirst),
            )
            const [winner, loser] = putWaiters.splice(0)
            resumeLosingPut = loser!.resume
            winner!.resume()
          }
        })
      }
      if (conflictNextPut) {
        conflictNextPut = false
        return error(412, 'PreconditionFailed')
      }
      if (throttleNextPut) {
        throttleNextPut = false
        return error(503, 'SlowDown')
      }
      const object = objects.get(key)
      if (
        (req.headers['if-none-match'] === '*' && object) ||
        (req.headers['if-match'] !== undefined &&
          req.headers['if-match'] !== object?.etag)
      )
        return error(412, 'PreconditionFailed')
      if (!req.headers['if-match'] && !req.headers['if-none-match'])
        return error(400, 'MissingCondition')
      if (interruptResolution && body.includes('SIGNAL_RESOLVED')) {
        interruptResolution = false
        return error(503, 'SlowDown')
      }
      const etag = `"${++serial}"`
      objects.set(key, { body, etag })
      resumeLosingPut?.()
      resumeLosingPut = undefined
      if (loseNextPut || ambiguousNextPut) {
        loseNextPut = false
        if (ambiguousNextPut) {
          ambiguousNextPut = false
          failNextGet = true
        }
        record.status = 0 // connection lost: no HTTP response reached the client
        req.socket.destroy()
        return
      }
      res.setHeader('etag', etag)
      end()
    } else if (req.method === 'DELETE') {
      if (failDelete) return error(503, 'SlowDown')
      objects.delete(key)
      res.statusCode = 204
      end()
    } else error(405, 'MethodNotAllowed')
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  return {
    objects,
    attempts,
    endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    holdPut: () => {
      let entered!: () => void
      let release!: () => void
      const reached = new Promise<void>(resolve => { entered = resolve })
      const wait = new Promise<void>(resolve => { release = resolve })
      heldPut = { entered, wait }
      return { reached, release }
    },
    truncateList: () => {
      truncateNextList = true
    },
    faultList: (fault: 'escape' | 'repeat' | 'overflow') => { listFault = fault },
    failDelete: () => { failDelete = true },
    losePut: () => {
      loseNextPut = true
    },
    throttlePut: () => {
      throttleNextPut = true
    },
    failGet: () => { failNextGet = true },
    racePuts: (first: 'checkpoint' | 'heartbeat') => {
      firstPut = first
    },
    conflictPut: () => {
      conflictNextPut = true
    },
    ambiguousPut: () => {
      ambiguousNextPut = true
    },
    raceGets: () => {
      holdGets = 2
    },
    interruptResolution: () => {
      interruptResolution = true
    },
    close: () =>
      new Promise<void>((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      ),
  }
}
