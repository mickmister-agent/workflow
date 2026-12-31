// Opt-in entry point; never invoked by normal test/build. No secrets in argv/logs.
import { privateCapture, providerConfig, qualificationReport } from './run.js'
let capture: Awaited<ReturnType<typeof privateCapture>> | undefined
try {
  const config = providerConfig()
  capture = await privateCapture(process.env.S3_QUALIFY_CAPTURE_PATH)
  const output = await qualificationReport(config, { capture })
  console.log(JSON.stringify(output))
  if (!output.pass) process.exitCode = 1
} catch {
  const output = { pass: false, message: 'Qualification failed; configuration and SDK errors suppressed.' }
  if (capture) await capture.writeFile(`${JSON.stringify(output)}\n`)
  console.error(JSON.stringify(output)); process.exitCode = 1
} finally { await capture?.close() }
