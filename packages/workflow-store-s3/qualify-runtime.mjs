// Opt-in only. Build maintained core/runtime/store first; never invoked by test/build.
import {
  privateCapture,
  providerConfig,
  runQualification,
} from './qualification/run.mjs'

let capture
let accounting
try {
  const config = providerConfig() // Validate consent before any network traffic.
  capture = await privateCapture(process.env.S3_QUALIFY_CAPTURE_PATH)
  const result = await runQualification(config, {
    observe: (value) => {
      accounting = value
    },
  })
  const output = { ...result, ...accounting }
  if (capture) await capture.writeFile(`${JSON.stringify(output, null, 2)}\n`)
  console.log(JSON.stringify(output))
} catch {
  const output = {
    pass: false,
    message:
      'Runtime qualification failed; credentials and SDK errors suppressed.',
    ...accounting,
  }
  if (capture) await capture.writeFile(`${JSON.stringify(output, null, 2)}\n`)
  console.error(JSON.stringify(output))
  process.exitCode = 1
} finally {
  await capture?.close()
}
