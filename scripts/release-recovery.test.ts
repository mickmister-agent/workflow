// Synthetic tooling proof: actual publication CLI; no real gh/network/DB.
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { readFileSync, writeFileSync, mkdirSync, mkdtempSync } from 'node:fs'
import { join, resolve, dirname } from 'node:path'
import { tmpdir } from 'node:os'
import { packages, repository, tag, digest, run } from './release-recovery.ts'

const root = mkdtempSync(join(tmpdir(), 'publication-test-'))
const output = join(root, 'artifacts'), bin = join(root, 'bin')
mkdirSync(output)
mkdirSync(bin)
const source = '1'.repeat(40)
const tracked = run('git', ['ls-files', '-z']).split('\0').filter(Boolean)
const sourceFiles = Object.fromEntries(tracked.map(file => [file, digest(readFileSync(file))]))
const entries = packages.map(([folder, version], index) => {
  const staging = join(root, folder)
  mkdirSync(join(staging, 'package', 'dist'), { recursive: true })
  writeFileSync(join(staging, 'package', 'dist', 'index.js'), 'export {}\n')
  const closure = Object.fromEntries(packages.slice(0, index).map(([p, v]) => [`@tanstack/${p}`, v]))
  writeFileSync(join(staging, 'package', 'package.json'), JSON.stringify({ name: `@tanstack/${folder}`, version, dependencies: closure }))
  const contents: Record<string, string> = {}
  if (index === 2) for (const file of ['DELIVERY_RECOVERY.md', 'SCHEMA_MIGRATIONS.md', 'migrations/0000_workflow_store.sql', 'migrations/0001_fair_timer_claims.sql', 'migrations/0002_delivery_recovery.sql']) {
    mkdirSync(dirname(join(staging, 'package', file)), { recursive: true })
    const bytes = readFileSync(`packages/${folder}/${file}`)
    writeFileSync(join(staging, 'package', file), bytes)
    contents[file] = digest(bytes)
  }
  const archive = `${folder}-${version}.tgz`
  run('tar', ['-czf', join(output, archive), '-C', staging, 'package'])
  const sha256 = digest(readFileSync(join(output, archive)))
  return { name: `@tanstack/${folder}`, version, archive, closure, contents, sha256, integrity: `sha256-${Buffer.from(sha256, 'hex').toString('base64')}` }
})
writeFileSync(join(output, 'manifest.json'), JSON.stringify({ repository, source, tag, sourceFiles, packages: entries }))
const assets = ['manifest.json', ...entries.map(p => p.archive)]
const config = join(root, 'config.json'), statePath = join(root, 'state.json')
writeFileSync(config, JSON.stringify({ source, tag, tracked, output, assets }))
// Controlled executables are the only gh/git visible to the production CLI.
writeFileSync(join(bin, 'git'), `#!${process.execPath}\nconst fs = require('node:fs'); const c = JSON.parse(fs.readFileSync(process.env.FAKE_CONFIG)); const a = process.argv.slice(2); if(a[0] === 'rev-parse') console.log(c.source); else if(a[0] === 'status') {} else if(a[0] === 'ls-files') process.stdout.write(c.tracked.join('\\0')+'\\0'); else process.exit(80);`, { mode: 0o755 })
writeFileSync(join(bin, 'tar'), '#!/bin/sh\nPATH=/usr/bin:/bin exec /usr/bin/tar "$@"\n', { mode: 0o755 })
function fakeGh() {
  const fs = require('node:fs'), path = require('node:path')
  const c = JSON.parse(fs.readFileSync(process.env.FAKE_CONFIG))
  const file = process.env.FAKE_STATE
  const s = JSON.parse(fs.readFileSync(file)), a = process.argv.slice(2)
  const save = () => fs.writeFileSync(file, JSON.stringify(s))
  const reply = (v: any) => { save(); console.log(JSON.stringify(v)) }
  const fail = () => { save(); console.error('PRIVATE-ERROR-SENTINEL'); process.exit(1) }
  s.calls.push(a)
  if (a[0] === 'api') {
    const endpoint = a.at(-1)
    if (endpoint.includes('/git/ref/')) return reply({ object: { type: 'commit', sha: c.source } })
    if (endpoint.includes('/releases/tags/')) {
      s.byTag++
      if (!s.release || s.release.draft) return fail() // Models draft-by-tag 404.
      return reply(s.release)
    }
    if (endpoint.endsWith('/releases?per_page=100')) return reply([[], s.release ? [s.release, ...(s.duplicate ? [s.release] : [])] : []])
    if (endpoint.endsWith('/releases/73/assets?per_page=100')) return reply(s.assets.map((name: string) => ({ name })))
    if (endpoint.endsWith('/releases/73')) return reply(s.release)
    return fail()
  }
  const op = a[1]
  if (op === 'download') {
    const name = a[a.indexOf('--pattern') + 1]
    if (!s.assets.includes(name)) return fail()
    fs.copyFileSync(path.join(c.output, name), path.join(a[a.indexOf('--dir') + 1], name))
    if (s.corrupt) fs.writeFileSync(path.join(a[a.indexOf('--dir') + 1], name), 'bad')
    return reply(null)
  }
  s.effects.push(op)
  if (op === 'create') {
    if (s.release) return fail()
    s.release = { id: 73, tag_name: c.tag, target_commitish: c.source, name: c.tag, draft: true }
    if (s.createdConflict) s.release.target_commitish = '2'.repeat(40)
    if (s.createdWrongTag) s.release.tag_name = 'wrong-tag'
    if (s.createdWrongName) s.release.name = 'wrong-name'
    if (s.createdMissing) s.release = null
    if (s.createdPublished) s.release.draft = false
    if (s.createdAssets) s.assets = [c.assets[0]]
  } else if (op === 'upload') {
    const name = path.basename(a[3])
    if (s.assets.includes(name) || a.includes('--clobber')) return fail()
    s.assets.push(name)
  } else if (op === 'edit') {
    if (!a.includes('--draft=false') || s.assets.length !== c.assets.length) return fail()
    s.release.draft = false
  } else return fail()
  save()
  if (s.uncertain === op) return fail() // Applied effect, acknowledgement lost.
  return reply(null)
}
writeFileSync(join(bin, 'gh'), `#!${process.execPath}\n(${fakeGh.toString()})();`, { mode: 0o755 })
const published = { id: 73, tag_name: tag, target_commitish: source, name: tag, draft: false }
function scenario(options: any, ok: boolean, effects: string[], stage?: string) {
  writeFileSync(statePath, JSON.stringify({ calls: [], effects: [], byTag: 0, assets: [], ...options }))
  const result = spawnSync(process.execPath, ['--experimental-strip-types', resolve('scripts/release-recovery.ts'), 'publish', output], {
    encoding: 'utf8', env: { PATH: bin, TMPDIR: root, FAKE_CONFIG: config, FAKE_STATE: statePath, GITHUB_REPOSITORY: repository, GITHUB_SHA: source, GITHUB_EVENT_NAME: 'push', GITHUB_REF: `refs/tags/${tag}` },
  })
  assert.equal(result.status, ok ? 0 : 1, result.stderr)
  assert(!result.stderr.includes('PRIVATE-ERROR-SENTINEL'))
  if (stage) assert(result.stderr.includes(`stage: ${stage}`))
  const state = JSON.parse(readFileSync(statePath, 'utf8'))
  assert.deepEqual(state.effects, effects)
  assert.equal(state.byTag, 0)
  return state
}
const effects = ['create', ...assets.map(() => 'upload'), 'edit']
const fresh = scenario({}, true, effects)
assert.equal(fresh.release.draft, false)
assert.deepEqual(fresh.assets, assets)
assert.deepEqual(fresh.calls.filter((a: string[]) => a[0] === 'release').map((a: string[]) => a[1]), ['create', ...assets.map(() => 'upload'), ...assets.map(() => 'download'), 'edit', ...assets.map(() => 'download')])
scenario({ release: published, assets }, true, [])
for (const field of ['target_commitish', 'name']) scenario({ release: { ...published, [field]: 'conflict' }, assets }, false, [], 'existing-release-reconciliation')
scenario({ release: published, assets: assets.slice(1) }, false, [])
scenario({ release: { ...published, draft: true }, assets }, false, [])
scenario({ release: published, assets: [...assets, assets[0]] }, false, [])
scenario({ release: published, assets: [...assets, 'unexpected'] }, false, [])
scenario({ release: published, assets, corrupt: true }, false, [])
scenario({ release: published, assets, duplicate: true }, false, [], 'existing-release-discovery')
for (const option of ['createdConflict', 'createdWrongTag', 'createdWrongName', 'createdMissing', 'createdPublished', 'createdAssets']) scenario({ [option]: true }, false, ['create'], 'created-draft-discovery')
for (const [op, expected, stage] of [
  ['create', ['create'], 'draft-create'],
  ['upload', ['create', 'upload'], 'asset-upload-1'],
  ['edit', effects, 'draft-publish'],
] as const) scenario({ uncertain: op }, false, [...expected], stage)
console.log('Publication regression passed: fresh draft/list/by-ID, verified downloads/publish, read-only reconciliation, conflict/incomplete/draft refusals, uncertain-effect stop without replay. Synthetic tooling proof only.')
