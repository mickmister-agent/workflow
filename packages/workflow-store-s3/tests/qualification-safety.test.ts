import { mkdtemp, readFile, rm, stat } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, expect, it, vi } from 'vitest'
import { privateCapture, providerConfig } from '../qualification/run.mjs'

afterEach(() => vi.unstubAllEnvs())

it('requires explicit consent, the qualification namespace and credential-free HTTPS URL', () => {
  vi.stubEnv('S3_QUALIFY_WRITE', '')
  expect(() => providerConfig()).toThrow('consent')
  vi.stubEnv('S3_QUALIFY_WRITE', 'I_ACCEPT_ISOLATED_TEST_WRITES')
  vi.stubEnv('S3_QUALIFY_ENDPOINT', 'http://127.0.0.1')
  vi.stubEnv('S3_QUALIFY_BUCKET', 'bucket')
  vi.stubEnv('S3_QUALIFY_PREFIX', 'qualification/local/')
  vi.stubEnv('S3_QUALIFY_ACCESS_KEY_ID', 'LOCAL_ONLY')
  vi.stubEnv('S3_QUALIFY_SECRET_ACCESS_KEY', 'LOCAL_ONLY')
  expect(() => providerConfig()).toThrow('HTTPS')
  vi.stubEnv('S3_QUALIFY_ENDPOINT', 'https://user:password@example.invalid')
  expect(() => providerConfig()).toThrow('HTTPS')
  vi.stubEnv('S3_QUALIFY_ENDPOINT', 'https://example.invalid')
  vi.stubEnv('S3_QUALIFY_PREFIX', 'production/')
  expect(() => providerConfig()).toThrow('qualification/')
  vi.stubEnv('S3_QUALIFY_PREFIX', 'qualification/local/')
  expect(providerConfig().prefix).toBe('qualification/local/')
})

it('creates private external captures exclusively and rejects source paths', async () => {
  await expect(
    privateCapture(join(process.cwd(), 'capture.json')),
  ).rejects.toThrow('outside source')
  const dir = await mkdtemp(join(tmpdir(), 's3-qualify-safety-'))
  try {
    const path = join(dir, 'capture.json')
    const file = await privateCapture(path)
    await file!.writeFile('{"pass":true}\n')
    await file!.close()
    expect((await stat(path)).mode & 0o777).toBe(0o600)
    expect(await readFile(path, 'utf8')).toBe('{"pass":true}\n')
    await expect(privateCapture(path)).rejects.toThrow()
  } finally {
    await rm(dir, { recursive: true })
  }
})
