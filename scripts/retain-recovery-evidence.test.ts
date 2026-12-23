import assert from 'node:assert/strict'
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, symlinkSync, unlinkSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { gunzipSync } from 'node:zlib'
import { createServer } from 'node:http'
import { spawnSync } from 'node:child_process'
import { resolve } from 'node:path'
import { seal, uploadOnce } from './retain-recovery-evidence.ts'
import { digest, run } from './release-recovery.ts'

const root = mkdtempSync(join(tmpdir(), 'capture-test-'))
const privateRoot = join(root, 'recovery-private')
const pgRoot = join(root, 'recovery-native-postgres')
mkdirSync(privateRoot)
mkdirSync(pgRoot)
mkdirSync(join(pgRoot, 'data'))
mkdirSync(join(pgRoot, 'socket'))
writeFileSync(join(privateRoot, 'observation.json'), '{"payload":"private-fixture"}')
writeFileSync(join(pgRoot, 'data', 'PG_VERSION'), 'fixture')
const identity = { source: 'a'.repeat(40), runId: '123', attempt: '2', job: 'qualify' }
writeFileSync(join(pgRoot, 'stopped.json'), JSON.stringify({ source: identity.source, cleanStop: true }))
const captured = seal(root, identity, 'failure')
assert(captured.cleanStop)
const envelope = JSON.parse(gunzipSync(captured.bytes).toString())
assert.deepEqual(envelope.identity, identity)
assert.equal(envelope.qualification, 'failure')
assert(envelope.database.rawDatabaseIncluded)
for (const file of envelope.files) {
  const bytes = Buffer.from(file.base64, 'base64')
  assert.equal(bytes.length, file.length)
  assert.equal(digest(bytes), file.sha256)
}
assert(envelope.files.some((f: any) => f.path.endsWith('PG_VERSION')))
writeFileSync(join(pgRoot, 'data', 'postmaster.pid'), '123')
const running = seal(root, identity, 'failure')
assert(!running.cleanStop)
const live = JSON.parse(gunzipSync(running.bytes).toString())
assert(!live.database.rawDatabaseIncluded)
assert(!live.files.some((f: any) => f.path.includes('/data/')))
unlinkSync(join(pgRoot, 'data', 'postmaster.pid'))
symlinkSync('/etc/passwd', join(privateRoot, 'escape'))
assert.throws(() => seal(root, identity, 'failure'))
unlinkSync(join(privateRoot, 'escape'))
mkdirSync(join(privateRoot, 'node_modules'))
assert.throws(() => seal(root, identity, 'failure'))
const missingRoot = mkdtempSync(join(tmpdir(), 'capture-missing-'))
const missing = spawnSync(process.execPath, ['--experimental-strip-types', resolve('scripts/retain-recovery-evidence.ts')], {
  encoding: 'utf8', env: { ...process.env, RUNNER_TEMP: missingRoot, GITHUB_SHA: run('git', ['rev-parse', 'HEAD']).trim(), GITHUB_RUN_ID: '123', GITHUB_RUN_ATTEMPT: '2', GITHUB_JOB: 'qualify', RECOVERY_EVIDENCE_UPLOAD_URL: '', GH_TOKEN: '', GITHUB_TOKEN: '' },
})
assert.equal(missing.status, 1)
assert.match(missing.stderr, /missing upload capability/)
assert(readFileSync(join(missingRoot, 'recovery-evidence-operation', 'sealed.json.gz')).length > 0)
let requests = 0
let responseMode = 'success'
const server = createServer(async (request, response) => {
  requests++
  assert.equal(request.method, 'PUT')
  assert.equal(request.headers['content-type'], 'application/gzip')
  assert.equal(request.headers['if-none-match'], '*')
  const chunks = []
  for await (const chunk of request) chunks.push(chunk)
  assert.deepEqual(Buffer.concat(chunks), captured.bytes)
  if (responseMode === 'disconnect') { request.socket.destroy(); return }
  response.writeHead(responseMode === 'conflict' ? 412 : 200)
  response.end()
})
await new Promise<void>(r => server.listen(0, '127.0.0.1', r))
try {
  const address = server.address() as { port: number }
  const url = `http://127.0.0.1:${address.port}/one-private-fixture`
  const operation = join(root, 'success.json')
  await uploadOnce(url, captured.bytes, operation)
  assert.equal(JSON.parse(readFileSync(operation, 'utf8')).state, 'put-acknowledged-parent-readback-pending')
  await assert.rejects(() => uploadOnce(url, captured.bytes, operation))
  assert.equal(requests, 1)
  for (const mode of ['disconnect', 'conflict']) {
    responseMode = mode
    const path = join(root, `${mode}.json`)
    await assert.rejects(() => uploadOnce(url, captured.bytes, path), /reconciliation-needed/)
    assert.equal(JSON.parse(readFileSync(path, 'utf8')).state, 'reconciliation-needed')
    await assert.rejects(() => uploadOnce(url, captured.bytes, path))
  }
  assert.equal(requests, 3)
  for (const file of ['success.json', 'disconnect.json', 'conflict.json']) assert(!readFileSync(join(root, file), 'utf8').includes(url))
  console.log('Capture fixtures passed: exact identity/hash/length, failed qualification preserved, live DB excluded, symlink/node_modules refused; PUT headers/body, success, conflict, disconnect, no replay.')
} finally { server.closeAllConnections(); await new Promise<void>(r => server.close(() => r())) }
