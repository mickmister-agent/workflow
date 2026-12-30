// Opt-in only. Build maintained core/runtime/store first; never invoked by test/build.
import {
  privateCapture,
  providerConfig,
  qualificationReport,
} from './qualification/run.mjs'

let capture
try {
  const config = providerConfig() // Validate consent before any network traffic.
  capture = await privateCapture(process.env.S3_QUALIFY_CAPTURE_PATH)
  const output = await qualificationReport(config, { capture })
  if (output.pass) console.log(JSON.stringify(output))
  else {
    console.error(JSON.stringify(output))
    process.exitCode = 1
  }
} catch {
  const output = {
    pass: false,
    message:
      'Runtime qualification failed; credentials and SDK errors suppressed.',
  }
  if (capture) await capture.writeFile(`${JSON.stringify(output, null, 2)}\n`)
  console.error(JSON.stringify(output))
  process.exitCode = 1
} finally {
  await capture?.close()
}
