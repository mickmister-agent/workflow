// Intentionally separate from normal tests. NEVER runs through pnpm test/build.
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import {
  S3Client,
  PutObjectCommand,
  GetObjectCommand,
  ListObjectsV2Command,
  DeleteObjectCommand,
} from '@aws-sdk/client-s3'

if (process.env.S3_QUALIFY_WRITE !== 'I_ACCEPT_ISOLATED_TEST_WRITES')
  throw new Error('Explicit isolated-write consent required.')
const required = [
  'S3_QUALIFY_ENDPOINT',
  'S3_QUALIFY_BUCKET',
  'S3_QUALIFY_PREFIX',
  'S3_QUALIFY_ACCESS_KEY_ID',
  'S3_QUALIFY_SECRET_ACCESS_KEY',
]
for (const name of required)
  if (!process.env[name]) throw new Error(`Missing ${name}`)
const prefix = process.env.S3_QUALIFY_PREFIX
if (!/^qualification\/[a-zA-Z0-9_-]+\/$/.test(prefix))
  throw new Error('Prefix must be qualification/<isolated-name>/')
const endpoint = new URL(process.env.S3_QUALIFY_ENDPOINT)
if (endpoint.protocol !== 'https:' || endpoint.username || endpoint.password)
  throw new Error('Private HTTPS endpoint required.')
const client = new S3Client({
  endpoint: endpoint.href,
  region: 'auto',
  forcePathStyle: true,
  maxAttempts: 1,
  credentials: {
    accessKeyId: process.env.S3_QUALIFY_ACCESS_KEY_ID,
    secretAccessKey: process.env.S3_QUALIFY_SECRET_ACCESS_KEY,
  },
})
const Bucket = process.env.S3_QUALIFY_BUCKET
const Key = `${prefix}${randomUUID()}`
const put = (Body, conditions) =>
  client.send(new PutObjectCommand({ Bucket, Key, Body, ...conditions }))
const pause = () => new Promise((resolve) => setTimeout(resolve, 1500))
const conflict = (error) =>
  [409, 412].includes(error?.$metadata?.httpStatusCode)
try {
  const created = await put('initial', { IfNoneMatch: '*' })
  assert.ok(created.ETag)
  const first = await client.send(new GetObjectCommand({ Bucket, Key }))
  assert.equal(await first.Body.transformToString(), 'initial')
  assert.equal(first.ETag, created.ETag)
  await pause()
  await assert.rejects(put('must-not-exist', { IfNoneMatch: '*' }), conflict)
  await pause()
  const racers = await Promise.allSettled([
    put('left', { IfMatch: created.ETag }),
    put('right', { IfMatch: created.ETag }),
  ])
  assert.equal(racers.filter((r) => r.status === 'fulfilled').length, 1)
  const loser = racers.find((r) => r.status === 'rejected')
  // Throttling is not evidence of conditional correctness: fail qualification rather than retry.
  assert.ok(conflict(loser.reason))
  const winner = racers.find((r) => r.status === 'fulfilled').value
  const latest = await client.send(new GetObjectCommand({ Bucket, Key }))
  assert.equal(latest.ETag, winner.ETag)
  assert.ok(['left', 'right'].includes(await latest.Body.transformToString()))
  await pause()
  await assert.rejects(put('stale', { IfMatch: created.ETag }), conflict)
  const listed = await client.send(
    new ListObjectsV2Command({ Bucket, Prefix: Key }),
  )
  assert.ok(listed.Contents?.some((item) => item.Key === Key))
  console.log(
    'PASS: direct read/list, create condition, single-winner conditional race, stale ETag rejection. No production qualification implied.',
  )
} finally {
  // Only the UUID created by this invocation; never prefix-wide cleanup.
  await pause()
  await client.send(new DeleteObjectCommand({ Bucket, Key }))
  client.destroy()
}
