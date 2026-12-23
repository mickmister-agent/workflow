import { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import assert from 'node:assert/strict'
import { run } from './release-recovery.ts'

try {
  assert(process.env.RUNNER_TEMP)
  assert(!process.env.GH_TOKEN && !process.env.GITHUB_TOKEN)
  const root = join(process.env.RUNNER_TEMP, 'recovery-native-postgres')
  const data = join(root, 'data')
  const socket = join(root, 'socket')
  const marker = join(root, 'bin')
  if (process.argv[2] === 'start') {
    mkdirSync(root, { mode: 0o700 })
    mkdirSync(socket, { mode: 0o700 })
    // Native Ubuntu packages, never Docker, Fly or a shared system cluster.
    run('sudo', ['apt-get', 'update', '-qq'])
    run('sudo', ['apt-get', 'install', '-y', 'postgresql', 'postgresql-client'])
    const bin = run('pg_config', ['--bindir']).trim()
    assert(bin.startsWith('/usr/lib/postgresql/'))
    writeFileSync(marker, bin)
    run(join(bin, 'initdb'), ['-D', data, '--auth-local=trust', '--auth-host=reject', '--username=recovery'])
    run(join(bin, 'pg_ctl'), ['-D', data, '-l', join(root, 'server.log'), '-o', `-k ${socket} -h '' -p 55439`, '-w', 'start'])
    run(join(bin, 'createdb'), ['-h', socket, '-p', '55439', '-U', 'recovery', 'recovery'])
    assert(process.env.GITHUB_ENV)
    appendFileSync(process.env.GITHUB_ENV, `RECOVERY_DATABASE_URL=postgresql://recovery@localhost:55439/recovery?host=${encodeURIComponent(socket)}\n`)
    console.log('Owned runner-native PostgreSQL initialized; database and raw logs remain runner-private.')
  } else if (process.argv[2] === 'stop') {
    if (existsSync(marker) && existsSync(join(data, 'postmaster.pid'))) {
      const bin = readFileSync(marker, 'utf8')
      assert(bin.startsWith('/usr/lib/postgresql/') && !bin.includes('\n'))
      run(join(bin, 'pg_ctl'), ['-D', data, '-m', 'fast', '-w', 'stop'])
      writeFileSync(join(root, 'stopped.json'), JSON.stringify({ cleanStop: true, source: process.env.GITHUB_SHA }), { mode: 0o600 })
    }
  } else throw new Error('Unknown operation')
} catch (error: any) {
  try {
    if (process.env.RUNNER_TEMP) {
      const evidence = join(process.env.RUNNER_TEMP, 'recovery-private')
      mkdirSync(evidence, { recursive: true, mode: 0o700 })
      writeFileSync(join(evidence, `postgres-${process.argv[2]}-failure.log`), `${error.stdout ?? ''}\n${error.stderr ?? ''}`, { mode: 0o600 })
    }
  } catch { /* Never expose private subprocess output. */ }
  console.error('Owned native PostgreSQL operation failed; inspect runner-private evidence.')
  process.exitCode = 1
}
