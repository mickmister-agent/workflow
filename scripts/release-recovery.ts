import { createHash } from 'node:crypto'
import { execFileSync } from 'node:child_process'
import { readFileSync, writeFileSync, mkdirSync, readdirSync, mkdtempSync, renameSync } from 'node:fs'
import { resolve, join, dirname } from 'node:path'
import { tmpdir } from 'node:os'
import assert from 'node:assert/strict'
import { pathToFileURL } from 'node:url'

export const repository = 'mickmister-agent/workflow'
export const tag = 'recovery-0.0.6-recovery.4'
export const packages = [
  ['workflow-core', '0.0.5-recovery.4'],
  ['workflow-runtime', '0.0.4-recovery.4'],
  ['workflow-store-drizzle-postgres', '0.0.6-recovery.4'],
  ['workflow-store-s3', '0.0.1-recovery.4'],
] as const
// Both adapters depend on core/runtime, never on each other.
export const closureFor = (index: number) => Object.fromEntries(packages.slice(0, Math.min(index, 2)).map(([p, v]) => [`@tanstack/${p}`, v]))
export function contentFiles(folder: string): string[] {
  const pkg = json(`packages/${folder}/package.json`)
  const includes = [...pkg.files, 'README.md', 'LICENSE'] as string[]
  return run('git', ['ls-files', '-z', `packages/${folder}/`]).split('\0').filter(file => file.startsWith(`packages/${folder}/`))
    .map(file => file.slice(`packages/${folder}/`.length))
    .filter(file => includes.some(entry => file === entry || file.startsWith(entry.replace(/\/$/, '') + '/'))).sort()
}
export const digest = (b: string | Buffer) => createHash('sha256').update(b).digest('hex')
export function run(cmd: string, args: string[], cwd = process.cwd()): string {
  return execFileSync(cmd, args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], maxBuffer: 64 * 1024 * 1024 })
}
const json = (p: string) => JSON.parse(readFileSync(p, 'utf8'))
export function guard() {
  assert.equal(process.version, 'v22.23.5')
  assert.equal(process.env.GITHUB_REPOSITORY, repository)
  const sha = run('git', ['rev-parse', 'HEAD']).trim()
  assert.match(sha, /^[0-9a-f]{40}$/)
  assert.equal(sha, process.env.GITHUB_SHA)
  assert.equal(run('git', ['status', '--porcelain', '--untracked-files=no']).trim(), '')
  if (process.env.GITHUB_EVENT_NAME === 'push') {
    assert.equal(process.env.GITHUB_REF, `refs/tags/${tag}`)
    assert.equal(run('git', ['rev-parse', `${tag}^{commit}`]).trim(), sha)
  } else assert.equal(process.env.GITHUB_EVENT_NAME, 'workflow_dispatch')
  assert.equal(json('package.json').packageManager, 'pnpm@10.33.2')
  return sha
}
export function verify(directory: string, expectedSha: string) {
  const manifest = json(join(directory, 'manifest.json'))
  assert.equal(manifest.repository, repository)
  assert.equal(manifest.tag, tag)
  assert.equal(manifest.source, expectedSha)
  assert.match(manifest.source, /^[0-9a-f]{40}$/)
  assert.equal(typeof manifest.sourceFiles, 'object')
  assert.deepEqual(Object.keys(manifest.sourceFiles).sort(), run('git', ['ls-files', '-z']).split('\0').filter(Boolean).sort())
  for (const [file, hash] of Object.entries(manifest.sourceFiles) as [string, string][]) {
    assert(!file.startsWith('/') && !file.split('/').includes('..'))
    assert.equal(digest(readFileSync(file)), hash)
  }
  assert.deepEqual(manifest.packages.map((p: any) => [p.name, p.version]), packages.map(([p, v]) => [`@tanstack/${p}`, v]))
  assert.equal(manifest.packages.length, packages.length)
  for (const [i, p] of manifest.packages.entries()) {
    assert.equal(p.archive, `${packages[i][0]}-${p.version}.tgz`)
    const bytes = readFileSync(join(directory, p.archive))
    assert.equal(p.sha256, digest(bytes))
    assert.equal(p.integrity, `sha256-${createHash('sha256').update(bytes).digest('base64')}`)
    const list = run('tar', ['-tzf', join(directory, p.archive)]).trim().split('\n')
    assert(list.includes('package/dist/index.js'))
    const packed = JSON.parse(run('tar', ['-xOzf', join(directory, p.archive), 'package/package.json']))
    assert.equal(packed.name, p.name)
    assert.equal(packed.version, p.version)
    const closure = Object.fromEntries(Object.entries(packed.dependencies ?? {}).filter(([name]) => name.startsWith('@tanstack/workflow-')))
    const expected = closureFor(i)
    assert.deepEqual(closure, expected)
    assert.deepEqual(p.closure, expected)
    for (const [file, hash] of Object.entries(p.contents) as [string, string][]) {
      const packagedHash = digest(run('tar', ['-xOzf', join(directory, p.archive), `package/${file}`]))
      assert.equal(packagedHash, hash)
      assert.equal(packagedHash, manifest.sourceFiles[`packages/${packages[i][0]}/${file}`], 'Packaged content differs from verified source')
    }
    assert.deepEqual(Object.keys(p.contents).sort(), contentFiles(packages[i][0]))
  }
  assert.deepEqual(readdirSync(directory).sort(), ['manifest.json', ...manifest.packages.map((p: any) => p.archive)].sort())
  return manifest
}
function assemble(directory: string) {
  const source = guard()
  assert.equal(run('pnpm', ['--version']).trim(), '10.33.2')
  mkdirSync(directory) // Refuse an existing output directory.
  const entries = packages.map(([folder, version], i) => {
    const pkg = json(`packages/${folder}/package.json`)
    assert.equal(pkg.version, version)
    run('pnpm', ['--dir', `packages/${folder}`, 'pack', '--pack-destination', directory])
    const produced = readdirSync(directory).filter(p => p.endsWith('.tgz') && p.includes(folder))
    assert.equal(produced.length, 1)
    const archive = `${folder}-${version}.tgz`
    // pnpm uses a scope prefix; normalize only the owned new archive name.
    renameSync(join(directory, produced[0]), join(directory, archive))
    const bytes = readFileSync(join(directory, archive))
    const contents: Record<string, string> = {}
    for (const file of contentFiles(folder)) {
      contents[file] = digest(readFileSync(`packages/${folder}/${file}`))
    }
    const closure = closureFor(i)
    return { name: pkg.name, version, archive, sha256: digest(bytes), integrity: `sha256-${createHash('sha256').update(bytes).digest('base64')}`, closure, contents }
  })
  const sourceFiles = Object.fromEntries(run('git', ['ls-files', '-z']).split('\0').filter(Boolean).map(file => [file, digest(readFileSync(file))]))
  writeFileSync(join(directory, 'manifest.json'), JSON.stringify({ repository, source, tag, sourceFiles, packages: entries }, null, 2) + '\n')
  verify(directory, source)
}
let publicationStage = 'not-started'
function publish(directory: string) {
  publicationStage = 'source-guard'
  const source = guard()
  assert.equal(process.env.GITHUB_EVENT_NAME, 'push')
  publicationStage = 'closure-verification'
  const manifest = verify(directory, source)
  const gh = (args: string[]) => run('gh', args)
  // Read remote tag and release identity before any mutation. Annotated tags are
  // deliberately refused: this release uses an exact lightweight commit tag.
  const checkTag = () => {
    const remoteTag = JSON.parse(gh(['api', `repos/${repository}/git/ref/tags/${tag}`]))
    assert.equal(remoteTag.object.type, 'commit')
    assert.equal(remoteTag.object.sha, source)
  }
  publicationStage = 'initial-tag-verification'
  checkTag()
  const matchingReleases = () => {
    const releases = JSON.parse(gh(['api', '--paginate', '--slurp', `repos/${repository}/releases?per_page=100`])).flat()
    const matches = releases.filter((r: any) => r.tag_name === tag)
    assert(matches.length <= 1, 'Ambiguous release identity')
    return matches
  }
  publicationStage = 'existing-release-discovery'
  let release = matchingReleases()[0]
  const checkIdentity = (r: any) => {
    assert(Number.isSafeInteger(r.id) && r.id > 0)
    assert.equal(r.tag_name, tag)
    assert.equal(r.target_commitish, source)
    assert.equal(r.name, tag)
  }
  const readRelease = (id: number) => {
    const r = JSON.parse(gh(['api', `repos/${repository}/releases/${id}`]))
    assert.equal(r.id, id)
    checkIdentity(r)
    return r
  }
  const assets = ['manifest.json', ...manifest.packages.map((p: any) => p.archive)]
  const checkRemote = (r: any, complete: boolean) => {
    checkIdentity(r)
    const existing = JSON.parse(gh(['api', '--paginate', '--slurp', `repos/${repository}/releases/${r.id}/assets?per_page=100`])).flat()
    assert.equal(new Set(existing.map((a: any) => a.name)).size, existing.length)
    for (const a of existing) {
      assert(assets.includes(a.name))
      const target = mkdtempSync(join(tmpdir(), 'recovery-download-'))
      gh(['release', 'download', tag, '--repo', repository, '--pattern', a.name, '--dir', target])
      assert.equal(digest(readFileSync(join(target, a.name))), digest(readFileSync(join(directory, a.name))))
    }
    if (complete) assert.equal(existing.length, assets.length)
    return existing
  }
  if (release) {
    // Existing effects are reconciled read-only, never resumed/replayed. An
    // incomplete draft requires investigation, not another automatic write.
    publicationStage = 'existing-release-reconciliation'
    release = readRelease(release.id)
    assert.equal(release.draft, false, 'Existing draft: reconcile manually; no automatic publication')
    checkRemote(release, true)
    console.log('Existing immutable release matches; no writes performed.')
    return
  }
  publicationStage = 'draft-create'
  const response = gh(['api', '--method', 'POST', `repos/${repository}/releases`,
    '--raw-field', `tag_name=${tag}`, '--raw-field', `target_commitish=${source}`,
    '--raw-field', `name=${tag}`,
    '--raw-field', `body=Maintained package closure from ${source}. Package qualification only; not hosted task graph or Pi restoration.`,
    '--field', 'draft=true'])
  // The create response is authoritative. Never rediscover a successful or
  // uncertain create through a listing or the published-by-tag endpoint.
  publicationStage = 'create-response-validation'
  const created = JSON.parse(response)
  checkIdentity(created)
  assert.equal(created.draft, true)
  assert.deepEqual(created.assets, [], 'New draft must be empty')
  console.log(`Created release ID: ${created.id}`)
  publicationStage = 'created-ID-readback'
  release = readRelease(created.id)
  assert.equal(release.draft, true)
  publicationStage = 'created-assets-verification'
  assert.deepEqual(release.assets, [], 'New draft must be empty')
  assert.equal(checkRemote(release, false).length, 0, 'New draft must be empty')
  // Each write is attempted once. Any error stops, including uncertain effects.
  for (const [index, name] of assets.entries()) {
    publicationStage = `asset-upload-${index + 1}`
    gh(['release', 'upload', tag, join(directory, name), '--repo', repository])
  }
  publicationStage = 'draft-download-verification'
  release = readRelease(release.id)
  assert.equal(release.draft, true)
  checkRemote(release, true)
  publicationStage = 'prepublish-tag-verification'
  checkTag()
  publicationStage = 'draft-publish'
  gh(['release', 'edit', tag, '--repo', repository, '--draft=false'])
  publicationStage = 'published-identity-verification'
  const published = readRelease(release.id)
  assert.equal(published.draft, false)
  publicationStage = 'published-tag-verification'
  checkTag()
  publicationStage = 'published-download-verification'
  checkRemote(published, true)
  console.log('Published and downloaded exact source-bound package closure.')
}
function selftest() {
  assert.equal(digest('abc'), 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad')
  const root = mkdtempSync(join(tmpdir(), 'recovery-selftest-'))
  writeFileSync(join(root, 'manifest.json'), JSON.stringify({ repository: 'wrong' }))
  assert.throws(() => verify(root, '0'.repeat(40)))
  const originalRepository = process.env.GITHUB_REPOSITORY
  process.env.GITHUB_REPOSITORY = 'invalid/selftest'
  try { assert.throws(() => guard()) } finally {
    if (originalRepository === undefined) delete process.env.GITHUB_REPOSITORY
    else process.env.GITHUB_REPOSITORY = originalRepository
  }
  const output = join(root, 'artifacts')
  mkdirSync(output)
  const entries = packages.map(([folder, version], i) => {
    const staging = join(root, folder)
    mkdirSync(join(staging, 'package', 'dist'), { recursive: true })
    writeFileSync(join(staging, 'package', 'dist', 'index.js'), 'export {}\n')
    const closure = closureFor(i)
    writeFileSync(join(staging, 'package', 'package.json'), JSON.stringify({ name: `@tanstack/${folder}`, version, dependencies: closure }))
    const contents: Record<string, string> = {}
    for (const file of contentFiles(folder)) {
      mkdirSync(dirname(join(staging, 'package', file)), { recursive: true })
      writeFileSync(join(staging, 'package', file), readFileSync(`packages/${folder}/${file}`))
      contents[file] = digest(readFileSync(join(staging, 'package', file)))
    }
    const archive = `${folder}-${version}.tgz`
    run('tar', ['-czf', join(output, archive), '-C', staging, 'package'])
    const bytes = readFileSync(join(output, archive))
    return { name: `@tanstack/${folder}`, version, archive, closure, contents, sha256: digest(bytes), integrity: `sha256-${createHash('sha256').update(bytes).digest('base64')}` }
  })
  const source = '1'.repeat(40)
  const sourceFiles = Object.fromEntries(run('git', ['ls-files', '-z']).split('\0').filter(Boolean).map(file => [file, digest(readFileSync(file))]))
  const manifest = { repository, source, tag, sourceFiles, packages: entries }
  const save = () => writeFileSync(join(output, 'manifest.json'), JSON.stringify(manifest))
  save()
  verify(output, source)
  assert.throws(() => verify(output, '2'.repeat(40)))
  entries[1].version = '0.0.4'
  save()
  assert.throws(() => verify(output, source))
  entries[1].version = packages[1][1]
  entries[2].contents['migrations/0002_delivery_recovery.sql'] = 'bad'
  save()
  assert.throws(() => verify(output, source))
  const sql = 'migrations/0002_delivery_recovery.sql'
  entries[2].contents[sql] = sourceFiles[`packages/workflow-store-drizzle-postgres/${sql}`]
  save()
  verify(output, source)
  // Reject self-consistent S3 code tampering, missing harness/docs, and an
  // accidental adapter-to-adapter dependency even with recomputed digests.
  const s3 = entries[3]
  const s3Root = join(root, 'workflow-store-s3', 'package')
  const s3Archive = join(output, s3.archive)
  const repackS3 = () => {
    run('tar', ['-czf', s3Archive, '-C', join(root, 'workflow-store-s3'), 'package'])
    const bytes = readFileSync(s3Archive)
    s3.sha256 = digest(bytes)
    s3.integrity = `sha256-${createHash('sha256').update(bytes).digest('base64')}`
    save()
  }
  writeFileSync(join(s3Root, 'src/index.ts'), '// changed code\n')
  s3.contents['src/index.ts'] = digest('// changed code\n')
  repackS3()
  assert.throws(() => verify(output, source), /Packaged content differs from verified source/)
  writeFileSync(join(s3Root, 'src/index.ts'), readFileSync('packages/workflow-store-s3/src/index.ts'))
  s3.contents['src/index.ts'] = sourceFiles['packages/workflow-store-s3/src/index.ts']
  delete s3.contents['QUALIFICATION.md']
  repackS3()
  assert.throws(() => verify(output, source))
  s3.contents['QUALIFICATION.md'] = sourceFiles['packages/workflow-store-s3/QUALIFICATION.md']
  const s3Package = join(s3Root, 'package.json')
  const s3Metadata = readFileSync(s3Package, 'utf8')
  const extraDependency = JSON.parse(s3Metadata)
  extraDependency.dependencies['@tanstack/workflow-store-drizzle-postgres'] = packages[2][1]
  writeFileSync(s3Package, JSON.stringify(extraDependency))
  repackS3()
  assert.throws(() => verify(output, source))
  writeFileSync(s3Package, s3Metadata)
  repackS3()
  verify(output, source)
  console.log('S3 source tamper, missing qualification document and extraneous adapter dependency rejected.')
  // Adversarial fixture: changed SQL AND matching contents/archive digests,
  // but the independently verified committed source remains unchanged.
  writeFileSync(join(root, 'workflow-store-drizzle-postgres', 'package', sql), 'NOT THE COMMITTED SOURCE\n')
  const storeArchive = join(output, entries[2].archive)
  run('tar', ['-czf', storeArchive, '-C', join(root, 'workflow-store-drizzle-postgres'), 'package'])
  const changed = readFileSync(storeArchive)
  entries[2].contents[sql] = digest('NOT THE COMMITTED SOURCE\n')
  entries[2].sha256 = digest(changed)
  entries[2].integrity = `sha256-${createHash('sha256').update(changed).digest('base64')}`
  save()
  assert.throws(() => verify(output, source), /Packaged content differs from verified source/)
  console.log('R1: source-matching positive accepted; self-consistent changed SQL/manifest/archive rejected.')
  // Restore source-consistent store archive so this refusal tests corruption independently.
  writeFileSync(join(root, 'workflow-store-drizzle-postgres', 'package', sql), readFileSync(`packages/workflow-store-drizzle-postgres/${sql}`))
  run('tar', ['-czf', storeArchive, '-C', join(root, 'workflow-store-drizzle-postgres'), 'package'])
  const restored = readFileSync(storeArchive)
  entries[2].contents[sql] = sourceFiles[`packages/workflow-store-drizzle-postgres/${sql}`]
  entries[2].sha256 = digest(restored)
  entries[2].integrity = `sha256-${createHash('sha256').update(restored).digest('base64')}`
  save()
  verify(output, source)
  writeFileSync(join(output, entries[0].archive), 'corrupted')
  assert.throws(() => verify(output, source))
  console.log('Release tooling selftest passed: valid fixture, wrong source/version/content/archive refusals (no network or dependencies).')
}
if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  try {
    const [mode, dir = 'recovery-dist'] = process.argv.slice(2)
    if (mode === 'selftest') selftest()
    else if (mode === 'guard') guard()
    else if (mode === 'bootstrap') {
      guard()
      run('corepack', ['enable'])
      run('corepack', ['prepare', 'pnpm@10.33.2', '--activate'])
      assert.equal(run('pnpm', ['--version']).trim(), '10.33.2')
    }
    else if (mode === 'assemble') assemble(resolve(dir))
    else if (mode === 'verify') verify(resolve(dir), guard())
    else if (mode === 'publish') publish(resolve(dir))
    else throw new Error('Unknown operation')
  } catch {
    // Subprocess output can contain private DB/test details. Never echo it.
    console.error(`Recovery release operation failed (stage: ${publicationStage}); inspect runner-private evidence and reconcile any uncertain write read-only.`)
    process.exitCode = 1
  }
}
