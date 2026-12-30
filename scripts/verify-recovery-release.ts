import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { copyFileSync, mkdirSync, writeFileSync } from 'node:fs'
import { resolve, join } from 'node:path'
import { guard, verify, run } from './release-recovery.ts'

try {
  const source = guard()
  const directory = resolve(process.argv[2] ?? 'recovery-dist')
  const manifest = verify(directory, source)
  assert(process.env.RUNNER_TEMP)
  const archivesOnly = process.argv.includes('--archives-only')
  if (!archivesOnly) assert(process.env.RECOVERY_DATABASE_URL)
  assert(!process.env.GH_TOKEN && !process.env.GITHUB_TOKEN, 'No token permitted during consumer install/tests')
  const consumer = join(process.env.RUNNER_TEMP, 'recovery-consumer')
  mkdirSync(consumer, { mode: 0o700 })
  const dependencies = Object.fromEntries(manifest.packages.map((p: any) => [p.name, `file:${join(directory, p.archive)}`]))
  writeFileSync(join(consumer, 'package.json'), JSON.stringify({ private: true, type: 'module', packageManager: 'pnpm@10.33.2', dependencies: { ...dependencies, pg: '8.16.3', 'drizzle-orm': '0.45.2', '@opentelemetry/api': '1.9.1' }, pnpm: { overrides: dependencies } }, null, 2))
  const privateDir = join(process.env.RUNNER_TEMP, 'recovery-private')
  mkdirSync(privateDir, { recursive: true, mode: 0o700 })
  // This is an isolated non-workspace consumer; no sibling dependency links.
  try {
    writeFileSync(join(privateDir, 'consumer-install.log'), run('pnpm', ['install', '--ignore-scripts', '--no-frozen-lockfile'], consumer), { mode: 0o600 })
  } catch (error: any) {
    writeFileSync(join(privateDir, 'consumer-install.log'), `${error.stdout ?? ''}\n${error.stderr ?? ''}`, { mode: 0o600 })
    throw error
  }
  // A second install must consume the newly generated lock without resolution.
  writeFileSync(join(privateDir, 'consumer-frozen-install.log'), run('pnpm', ['install', '--ignore-scripts', '--frozen-lockfile'], consumer), { mode: 0o600 })
  writeFileSync(join(consumer, 'versions.json'), JSON.stringify(Object.fromEntries(manifest.packages.map((p: any) => [p.name.replace('@tanstack/', ''), p.version]))))
  copyFileSync('scripts/recovery-consumer-worker.ts', join(consumer, 'worker.ts'))
  copyFileSync('scripts/recovery-archive-worker.ts', join(consumer, 'archive-worker.ts'))
  copyFileSync('packages/workflow-store-s3/tests/transport.ts', join(consumer, 'transport.ts'))
  try {
    writeFileSync(join(privateDir, 'archive-worker.log'), run(process.execPath, ['--experimental-strip-types', 'archive-worker.ts'], consumer), { mode: 0o600 })
  } catch (error: any) {
    writeFileSync(join(privateDir, 'archive-worker.log'), `${error.stdout ?? ''}\n${error.stderr ?? ''}`, { mode: 0o600 })
    throw error
  }
  console.log('Credential-free four-archive compiled consumer and frozen reinstall passed (controlled loopback S3, not live provider).')
  copyFileSync(join(consumer, 'pnpm-lock.yaml'), join(privateDir, 'consumer-pnpm-lock.yaml'))
  // Worker verifies installed metadata and the actual transitive resolution
  // from each package; pnpm list's file-specifier display is not a version API.
  writeFileSync(join(privateDir, 'consumer-tree.json'), run('pnpm', ['list', '--json', '--depth', 'Infinity'], consumer), { mode: 0o600 })
  function worker(args: string[], kill = false) {
    const result = spawnSync(process.execPath, ['--experimental-strip-types', 'worker.ts', ...args], { cwd: consumer, encoding: 'utf8', timeout: 90_000, env: { ...process.env, NODE_PATH: '' } })
    writeFileSync(join(privateDir, `${args.join('-')}.log`), `${result.stdout ?? ''}\n${result.stderr ?? ''}`, { mode: 0o600 })
    if (kill) assert.equal(result.signal, 'SIGKILL')
    else { assert.equal(result.status, 0); assert.equal(result.error, undefined) }
    if (args[0] === 'migrate') {
      const line = result.stdout.split('\n').find(l => l.startsWith('Native PostgreSQL server version:'))
      assert(line)
      console.log(line)
    }
  }
  if (!archivesOnly) {
    worker(['migrate'])
    for (const kind of ['signal', 'approval']) for (const boundary of ['admitted', 'resolved', 'checkpoint']) {
      worker(['setup', kind, boundary])
      worker(['crash', kind, boundary], true)
      // Let the killed process's native lease expire. No custom replay/lease engine.
      await new Promise(r => setTimeout(r, 1500))
      worker(['recover', kind, boundary])
      worker(['read', kind, boundary])
      console.log(`Installed compiled packages: ${kind}/${boundary} passed; one resolution and one checkpointed effect.`)
    }
  }
  verify(directory, source)
  if (!archivesOnly) console.log('Native PostgreSQL package qualification passed (not full hosted graph or Pi session restoration).')
} catch {
  console.error('Fresh consumer qualification failed; inspect runner-private evidence. Payloads are intentionally not printed.')
  process.exitCode = 1
}
