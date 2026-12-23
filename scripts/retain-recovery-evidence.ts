// Private gzip JSON container, not an Actions artifact or release manifest.
import assert from 'node:assert/strict'
import { constants, closeSync, existsSync, fstatSync, lstatSync, mkdirSync, openSync, readFileSync, readdirSync, realpathSync, writeFileSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { gzipSync } from 'node:zlib'
import { pathToFileURL } from 'node:url'
import { digest, run } from './release-recovery.ts'

function owned(path: string, directory = false) {
  const st = lstatSync(path)
  assert(!st.isSymbolicLink() && st.uid === process.getuid!())
  assert(directory ? st.isDirectory() : st.isFile() && st.nlink === 1)
  return st
}
export function seal(base: string, identity: Record<string, string>, qualification: string) {
  assert.equal(realpathSync(base), resolve(base), 'Runner root must not traverse symlinks')
  owned(base, true)
  const files: { path: string, length: number, sha256: string, base64: string }[] = []
  const pgRoot = join(base, 'recovery-native-postgres')
  if (lstatSync(pgRoot, { throwIfNoEntry: false })) owned(pgRoot, true)
  if (lstatSync(join(pgRoot, 'data'), { throwIfNoEntry: false })) owned(join(pgRoot, 'data'), true)
  const running = existsSync(join(pgRoot, 'data', 'postmaster.pid'))
  let cleanStop = false
  if (existsSync(join(pgRoot, 'stopped.json'))) {
    owned(pgRoot, true)
    owned(join(pgRoot, 'stopped.json'))
    const stop = JSON.parse(readFileSync(join(pgRoot, 'stopped.json'), 'utf8'))
    cleanStop = stop.cleanStop === true && stop.source === identity.source && !running
  }
  const roots: Record<string, string> = {}
  function walk(path: string, relative: string) {
    const st = lstatSync(path)
    assert(!st.isSymbolicLink() && st.uid === process.getuid!(), 'Unowned or symlink capture refused')
    assert(!relative.split('/').includes('node_modules'))
    if (st.isDirectory()) {
      for (const name of readdirSync(path).sort()) walk(join(path, name), `${relative}/${name}`)
    } else {
      owned(path)
      const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW)
      try {
        const before = fstatSync(fd)
        assert.equal(before.ino, st.ino)
        const bytes = readFileSync(fd)
        const after = fstatSync(fd)
        assert.equal(before.size, after.size)
        assert.equal(before.mtimeMs, after.mtimeMs)
        files.push({ path: relative, length: bytes.length, sha256: digest(bytes), base64: bytes.toString('base64') })
      } finally { closeSync(fd) }
    }
  }
  for (const name of ['recovery-private', 'recovery-native-postgres']) {
    const path = join(base, name)
    const entry = lstatSync(path, { throwIfNoEntry: false })
    if (!entry) { roots[name] = 'absent'; continue }
    owned(path, true)
    roots[name] = 'present'
    // Failed stop: retain logs/metadata, never copy a live/inconsistent raw DB.
    for (const child of readdirSync(path).sort()) {
      if (name === 'recovery-native-postgres' && (child === 'data' || child === 'socket')) {
        owned(join(path, child), true)
        if (!cleanStop) continue
      }
      walk(join(path, child), `${name}/${child}`)
    }
  }
  return { bytes: gzipSync(Buffer.from(JSON.stringify({ format: 'recovery-private-v1', identity, qualification, roots,
    database: { cleanStop, running, rawDatabaseIncluded: cleanStop, consistency: cleanStop ? 'clean-shutdown' : 'not-qualified-no-raw-db' }, files }))), cleanStop }
}
export async function uploadOnce(url: string, bytes: Buffer, operation: string) {
  // Durable intent precedes fetch. Any subsequent invocation is read-only refusal.
  writeFileSync(operation, JSON.stringify({ state: 'reconciliation-needed', sha256: digest(bytes), length: bytes.length }), { flag: 'wx', mode: 0o600 })
  try {
    const response = await fetch(url, { method: 'PUT', body: bytes, headers: { 'Content-Type': 'application/gzip', 'If-None-Match': '*' }, redirect: 'error', signal: AbortSignal.timeout(120_000) })
    if (!response.ok) throw new Error('Unconfirmed transfer')
    // Never read/print the response body or endpoint. Parent must read back object.
    writeFileSync(operation, JSON.stringify({ state: 'put-acknowledged-parent-readback-pending', status: response.status, sha256: digest(bytes), length: bytes.length }), { mode: 0o600 })
  } catch { throw new Error('reconciliation-needed; no re-PUT') }
}
async function main() {
  assert(!process.env.GH_TOKEN && !process.env.GITHUB_TOKEN)
  const base = process.env.RUNNER_TEMP!
  assert(base)
  const identity = { source: run('git', ['rev-parse', 'HEAD']).trim(), runId: process.env.GITHUB_RUN_ID!, attempt: process.env.GITHUB_RUN_ATTEMPT!, job: process.env.GITHUB_JOB! }
  assert.equal(identity.source, process.env.GITHUB_SHA)
  assert.match(identity.source, /^[a-f0-9]{40}$/)
  assert.match(identity.runId, /^\d+$/)
  assert.match(identity.attempt, /^\d+$/)
  assert.match(identity.job, /^[a-zA-Z0-9_-]+$/)
  const operation = join(base, 'recovery-evidence-operation')
  // Never overwrite an earlier sealed intent, even when transfer result is unknown.
  mkdirSync(operation, { mode: 0o700 })
  const capture = seal(base, identity, process.env.RECOVERY_QUALIFICATION_STATUS ?? 'unknown')
  writeFileSync(join(operation, 'sealed.json.gz'), capture.bytes, { flag: 'wx', mode: 0o600 })
  const url = process.env.RECOVERY_EVIDENCE_UPLOAD_URL
  if (!url) throw new Error('missing-upload-capability; qualification/retention blocked')
  assert.equal(new URL(url).protocol, 'https:')
  await uploadOnce(url, capture.bytes, join(operation, 'transfer.json'))
  if (!capture.cleanStop) throw new Error('private-evidence-retained; clean database stop not established; qualification blocked')
  console.log('Private evidence PUT acknowledged; parent exact-object readback pending.')
}
if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  main().catch(error => {
    // Only fixed classifications, never exception text that might contain URL.
    const message = error instanceof Error ? error.message : ''
    console.error(message.startsWith('missing-upload-capability') ? 'Private retention blocked: missing upload capability.' : 'Private retention blocked/reconciliation-needed; inspect private operation metadata; never re-PUT.')
    process.exitCode = 1
  })
}
