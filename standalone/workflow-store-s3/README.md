# Standalone S3 workflow store candidate (private, not published)

Typed port of `packages/workflow-store-s3/src/index.ts` at approved `428c2b3`,
using **unmodified official npm `@tanstack/workflow-core@0.0.5` and
`@tanstack/workflow-runtime@0.0.4`**. This package does not depend on the repository
workspace, a fork, patches, copied runtime, private engine imports, or the
research `native-store`/untyped compatibility bridge. The original adapter,
fallback packages, and research remain unchanged.

This is a bounded Node candidate, **not production/R2 qualification**. Nothing
here publishes, tags, connects to cloud services, or installs scripts.

## Opt-in provider qualification

See [qualification/README.md](qualification/README.md) for the maintained strictly
compiled, consent-gated provider command, exact limits and local safety tests.
It uses this package's export and official npm dependencies only. Agents run
loopback tests only; parent reviews and runs provider code under Varlock. Local
success is not R2/provider qualification and does not change the limits below.

## Reproduce

Use the machine `pnpm` (10.33.2) from this directory:

```sh
pnpm install --ignore-workspace --frozen-lockfile --ignore-scripts
pnpm run typecheck
pnpm test
bash consumer.sh
```

The package has its own integrity-pinned lock, `private: true`, and public ESM
exports with emitted declarations. `tsc` uses `strict`, `noEmitOnError`, and
**no `skipLibCheck`** for both library and executable test graphs. Tests execute
compiled JavaScript importing the package export, not tsx-transpiled source.
Resolution checks require the exact official packages under this package's own
`.pnpm` tree. `consumer.sh` additionally copies only manifest/build products into
an owned temporary package outside the monorepo, installs it, compiles a separate
consumer against its declarations, executes it, and removes its temporary tree.
That extra smoke consumer installs afresh (not frozen); the substantive suite
uses the committed lock. No node_modules, build products, or captures are tracked.

## Usage and explicit worker boundary

```ts
import { createWorkflow } from '@tanstack/workflow-core'
import { createS3WorkflowStore, claimSingleRun } from '@candidate/workflow-store-s3'

const store = createS3WorkflowStore({
  bucket: 'private-bucket', prefix: 'dedicated/', conditionalWrites: true,
  client: { region: 'auto', endpoint: 'https://your-qualified-endpoint' },
})
const workflow = createWorkflow({ id: 'example', version: 'v1' })
  .handler(ctx => ctx.waitForEvent('answer', { id: 'answer' }))
await store.createRun({ runId: 'run-1', workflowId: workflow.id,
  workflowVersion: workflow.version, input: {}, now: Date.now() })
const worker = await claimSingleRun(store, {
  runId: 'run-1', owner: 'unique-worker-id', leaseMs: 60_000,
})
await worker.drive(workflow) // one successful claim and one drive only
store.close()
```

`conditionalWrites: true` acknowledges a **previously qualified** provider; it
does not itself qualify that provider. Dedicated namespace, no lifecycle deletion
or independent writers, and the documented size/scan bounds remain required.
The example does not perform any cloud request during tests.

`types.ts` owns the additional `RunWriteFence`, generation and exclusive pending
envelope types. It derives method arguments from official public store types,
not a copied runtime declaration. The resulting store is structurally assignable
to official `WorkflowExecutionStore` (checked without casts). **Do not pass it
directly to `defineWorkflowRuntime`**: upstream does not propagate generations,
its duplicate delivery fast path does not recover pending inboxes, and its sweep
preclaims then reclaims. Unfenced protected writes fail closed. Instead use the
explicit `claimSingleRun` API, which uses exported `createRunStoreAdapter` and
`runWorkflow` and binds the exact successful claim in its closure. There is no
global worker/sweep implementation. Host owns discovery, concurrency limits,
lease duration, and either calling `heartbeat()` when necessary or opting into
per-drive renewal. Claim methods on the
raw administrative store are retained, not advertised as a compatible upstream
runtime scheduler. `drive()` always attempts generation-aware release, including
on workflow identity mismatch. A claimed worker never driven must be released
explicitly with `release()`.

### Opt-in renewal for long single-run callbacks

Manual mode remains the default. To renew during `drive()`:

```ts
const worker = await claimSingleRun(store, {
  runId: 'run-1', owner: 'unique-worker-id', leaseMs: 60_000,
  autoRenew: { intervalMs: 10_000 },
})
// Inside workflow callbacks, wrap every protected model/tool/effect call:
// await worker.protect(signal => modelOrToolCall({ signal }))
// worker.signal is also available for host-level cooperative cancellation wiring.
await worker.drive(workflow)
```

Renewal uses the existing generation-aware heartbeat, with one recursive timeout,
not a scheduler, sweep, extra claim or retry loop. It starts only inside the one
`drive()`, never while an unused claim is waiting. An unused worker still needs
explicit `release()`. The positive finite interval must be shorter than the
lease (and fit a Node timeout). Renewal ticks are scheduled **after** the previous
renewal completes, so this is not a fixed wall-clock cadence.

All worker-owned checkpoint/event writes and manual/automatic heartbeats share a
FIFO for the entire GET / persisted pacing / conditional PUT operation. This
avoids invalidating our own snapshots; it does not serialize independent admin
clients or make conflicts safe to retry. Choose a lease with ample room for the
interval **plus queued paced writes, network latency and event-loop delay**.
Short leases/slow storage can still expire. Expiry is watched independently
while auto-renew is active, so even a stalled renewal aborts cooperative work.

The first failed mutation, failed protected ownership read, observed ownership
loss or local expiry latches failure, stops renewal, aborts `worker.signal`, and
denies later protected work/writes. `protect` supplies that same `AbortSignal` to
its callback; existing zero-argument callbacks continue to compile. Callers must
actually pass the signal to their model/tool clients. Manual mode has no renewal
or background expiry timer; `protect()` still checks the persisted lease expiry,
and manual heartbeat expiry/generation checks remain the store's responsibility.

Every drive exit (finish, pause, error, identity mismatch) and explicit release
stops both timers, closes the worker to new work, aborts its signal and waits for
queued/in-flight mutations before generation-aware release. Release is idempotent;
a failed release is reported, not retried. Timers are unreferenced; they do not
keep an otherwise idle Node process alive. No transport deadline is added: a
hung storage request can delay release until the host's configured SDK timeout.
The final success path rechecks latched failure after draining renewal, because
native core can swallow storage errors. Closed workers cannot be reused.

This is cooperative cancellation, **not rollback**: a signal cannot undo external
effects, force an arbitrary callback to return, or atomically fence a remote
receiver. An uncooperative callback can delay `drive()` returning after expiry.
Ownership loss without a protected call is detected at the next heartbeat (or
expiry), not via push notification. Receiver idempotency/fencing remains required.

Consumer consideration (not changed here):
`gh-agentic-workflows/experiments/remote-composition-protocol/src/development-pilot/pilot.ts`
already forwards a host signal to `openCodePlugin`, operation cancellation, and
`checkFixture`. A future S3-host integration should compose the worker signal with
that host signal, wrap each protected `turn`/check/effect, and explicitly decide
how post-failure interviews acquire authority; it must not reuse the failed
worker for those follow-ups. Its current in-memory runtime is unchanged.

The source port retains conditional GET/PUT publication, generation fencing,
exact durable inbox, native timer obligation in the pause publication, persisted
write pacing (default 1100ms), bounds, schedules, tombstones, and OTel transport
metrics/spans. One correctness tightening: even the **same owner** cannot claim
an unexpired lease. Owner names are not a way to take over a live generation.
`close()` is added for SDK lifecycle management.

## Admission is precise, not a delivery promise

Call `deliverSignal` / `deliverApproval` independently of worker execution:

* `delivered` means the exact envelope, workflow version and latest native wait
  history position were conditionally persisted **before acknowledgment**. It
  revokes the paused driver's lease, queues recovery, and cannot be overwritten
  by a second answer. `loadPendingDelivery` survives new clients/processes.
* `duplicate` means this exact identity AND envelope were already admitted,
  either pending or consumed. It is not an instruction to skip worker recovery:
  drive the known run if pending work remains. Changed content under an existing
  identity throws. A different second answer is not acknowledged.
* `not-waiting` / `not-found` are **not acknowledgments**. In particular, delivery
  before the native pause exists is rejected; there is no future-wait mailbox.
  Caller must retain the answer and explicitly resubmit when a wait exists.
* Wrong targets and unsupported states do not receive admission. The store
  requires the exact most recent native awaited event. Event resolution is
  checked against the admitted envelope and consumes it atomically with native
  history append. A failed resolution PUT leaves it pending for a fresh worker.

No automatic blind PUT retry exists. Conditional conflicts propagate; ambiguous
acknowledgments get one revision reconciliation GET, never another mutation.
An ambiguous **admission** without successful acknowledgment must be queried or
resubmitted with the identical identity/envelope; do not invent a new ID.

## Persistence interruption and protected work

Official core can swallow storage exceptions and classify them as application
errors. This candidate's single-drive writes record the **first failure** and
refuse all later writes, preventing false terminalization in the tested cut.
`drive()` checks that failure after draining the official iterable and throws.
It does not kill the process, poison a shared store, or interrupt unrelated runs.

Every protected external effect must go through `worker.protect(() => ...)`,
including direct calls after catching a failed native step. This checks drive
health and current lease generation before work. Workflow code that bypasses
this boundary is **not** protected. This is not an engine cancellation hook or a
bridge: it cannot cancel already-issued work, provide an atomic transaction with
an external service, or stop an arbitrary handler. A lease check can race with
subsequent expiry/takeover; receiver-side fencing/idempotency remains necessary.
Choose a sufficient lease and heartbeat policy for callback durations; the
opt-in renewal above adds cooperative abort, not forced cancellation.

A callback result whose checkpoint failed remains **unknown**, not magically
recovered. Do not blindly replay side effects. The native late-confirmation test
reuses the research's application-specific immutable intent/lookup protocol:
unknown receipts become typed unresolved step results, then native `waitForEvent`;
wakes are hints only and forged payloads are ignored. New lookup steps must find
an authoritative matching receipt before continuing. Intent-before-send can
sacrifice availability forever; receiver atomicity/retention is an application
contract, not something the adapter provides. This protocol is a test fixture,
not an extra adapter product API or general exactly-once guarantee.

## Verification at this increment

`pnpm run typecheck`, build, **16 compiled tests** (8 existing + 8 renewal/reentry), and
separately installed compiled consumer pass. The added loopback SDK tests cover
callback survival past the initial lease, actual not-claimable competitor denial,
both heartbeat-first and checkpoint-first overlap, failed renewal, expiry while
renewal is stalled, stale takeover, release draining, mismatch/unused teardown,
manual mode and latched ownership loss. Each teardown checks no further requests
over 1500ms. Request totals are logged, not billing projections. The unchanged research reproduction also passes all
**10 tests**, including its intentional old-adapter typecheck failure and byte
comparison of all 20 published source files against upstream `30511ad`.
The standalone build itself has **no expected/hidden type failures**.

| Standalone scenario (includes verification reads) | GET | PUT | failures |
| --- | ---: | ---: | ---: |
| Competing claims + same-owner takeover + denied stale mutations | 11 | 4 | 2 |
| Reply admission + failed native resolution + fresh-process recovery | 44 | 16 | 2 |
| Callback success / checkpoint 503 / blocked subsequent protected work / unrelated success | 25 | 12 | 3 |
| Late confirmation across three independent compiled workers | 53 | 26 | 2 |
| Approval admission + fresh-process native recovery | 31 | 13 | 1 |
| Native timer pause / explicit due admission / completion | 31 | 14 | — |
| Auto-renew long callback + heartbeat-first overlap + competitor | 24 | 14 | 1 |
| Checkpoint-first overlap + queued heartbeat | 14 | 8 | 1 |
| Auto-renew 503 + cooperative abort + denied continuation | 12 | 5 | 2 |
| Stalled renewal expiry + takeover + stale release | 12 | 5 | 2 |
| In-flight release + unused/mismatched worker teardown | 16 | 9 | 1 |
| Manual heartbeat + latched ownership loss | 7 | 4 | 1 |

Failures count expected initial 404s, injected errors and conflicts. SDK retries
are disabled. Late-confirmation receiver traffic is **one PUT, three GETs, one
applied effect**. Counts are measured/logged by controlled loopback SDK transport,
not billing projections. Timer test asserts >=1000ms spacing between PUTs.
Tests assert immutable history prefix, one native finish, no forged result,
pending-envelope preservation after failed resolution, exact nested reply and
approval output, all stale mutation paths (append/state/timer/heartbeat/release),
and single-generation ownership. SIGKILL occurs after each child result; pending
recovery starts in a different process. No fresh process inherits a live worker
closure. The parent transport/receiver remain alive: this is remote-store worker
recovery, not service/machine power-loss durability.

## Explicitly missing / not qualified

* No global sweep/discovery, ambient heartbeats outside an explicit drive, continuous timer driver,
  automatic schedule materialization or deployment/authorization integration.
  Raw bounded timer/schedule methods are ported, but only the explicit native
  timer path is exercised here; broad schedule behavior is not newly qualified.
* No arbitrary parallel/in-flight callback cancellation or exactly-once external
  work. No automatic reconciliation policy for an ordinary failed checkpoint.
* No general pre-wait mailbox. Early answers must remain with the sender until
  admitted. No promise that a late receipt resumes without another wake.
* No exhaustive crash-cut coverage (especially resolution-committed/state-save
  loss, lookup-checkpoint loss and release failure), receiver disk restart in
  this new suite, or multi-process service/machine failure. Existing research
  covers additional cuts but does not confer those guarantees on this package.
* No real R2/S3 provider, network partition, Cloudflare Worker bundling, corrupted
  full-document schema validation or adversarial writer qualification. The port
  retains the original shallow document decoder and bounded storage costs.
* OTel instrumentation is preserved from the source adapter (low-cardinality
  labels, no payload/key attributes), but this increment has no new real SDK
  exporter/back-end qualification. Measured request counts use transport records.

Review/integration belongs to the parent. No cloud, publish, tag, or push action
is part of this change.
