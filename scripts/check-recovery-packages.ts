import { mkdirSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import assert from 'node:assert/strict'
import { packages, run, guard } from './release-recovery.ts'
try {
  guard()
  assert(!process.env.GH_TOKEN && !process.env.GITHUB_TOKEN)
  assert(process.env.RUNNER_TEMP)
  const evidence = join(process.env.RUNNER_TEMP, 'recovery-private')
  mkdirSync(evidence, { recursive: true, mode: 0o700 })
  const check = (label: string, args: string[]) => {
    try {
      writeFileSync(join(evidence, `${label}.log`), run('pnpm', args), { mode: 0o600 })
    } catch (error: any) {
      writeFileSync(join(evidence, `${label}.log`), `${error.stdout ?? ''}\n${error.stderr ?? ''}`, { mode: 0o600 })
      throw new Error(`Failed ${label}`)
    }
    console.log(`${label}: passed`)
  }
  for (const [name] of packages) {
    check(`${name}-tests`, ['exec', 'vitest', 'run', '--config', `packages/${name}/vitest.config.ts`, ...(name.endsWith('postgres') ? ['--maxWorkers', '1'] : [])])
    check(`${name}-types`, ['exec', 'tsc', '--noEmit', '-p', `packages/${name}/tsconfig.json`])
    check(`${name}-build`, ['--filter', `@tanstack/${name}`, 'build'])
    check(`${name}-publint`, ['exec', 'publint', `packages/${name}`])
  }
  check('docs', ['run', 'test:docs'])
  check('workspace-consistency', ['run', 'test:sherif'])
} catch {
  console.error('Package checks failed; inspect runner-private logs. No test payloads printed.')
  process.exitCode = 1
}
