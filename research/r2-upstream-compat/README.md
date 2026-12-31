# R2-only execution without an engine fork: compatibility experiment

**Not production code or R2 qualification.** This directory is the only intended
change. It tests official npm `@tanstack/workflow-core@0.0.5` and
`@tanstack/workflow-runtime@0.0.4`, the unchanged S3 adapter and controlled HTTP
transport at `8f1afda5fc63f4b59fe566eee68171a794fe75e5`, and upstream
`30511ade64f4239127f5443680a0cb3420e8ee66`.

## Reproduce

From the repository root (Node with `--import` support, machine `pnpm`, Git):

```sh
bash research/r2-upstream-compat/run.sh
```

The script creates its own temporary consumer **outside the workspace**, copies
only the experiment, extracts the unchanged adapter/transport from Git, and
installs with `--frozen-lockfile --ignore-scripts
--registry=https://registry.npmjs.org`. It pins the repository's pnpm 10.33.2,
shared machine store `/var/tmp/vibe-kanban/worktrees/.pnpm-store`, and cache
`/home/vkuser/.cache/pnpm`. An empty consumer workspace prevents root overrides.
The registry lockfile includes integrity hashes. Runtime assertions verify the
real package paths are inside this consumer's `.pnpm`, not repository/sibling
workspace dependencies. Every one of the published packages' 20 source files is
byte-compared to upstream 30511ad. Execution imports package exports, not those
source files. `vd-disposable` was unavailable, so the script owns and removes only
its `mktemp` directory. No cloud, publishing, permissions, or production files.

The run intentionally **expects** the unchanged adapter's TypeScript compilation
to fail; behavioral exploration uses tsx transpilation. This is not a successful
adapter build. `boundary.ts` uses explicit `any` as an experimental structural
bridge to the adapter's additional public methods/fields; it does not imply that
upstream exports those types. A distributable adapter would need its own typed
extensions instead of importing fork-only `PendingRunDelivery`/`RunWriteFence`.

## Observed results

Final full run: **7 tests passed, 0 failed**, approximately 51 seconds of tests
plus installation/typecheck. Tests are sequential and use real wall time, actual
AWS SDK serialization/signing and loopback HTTP conditional PUTs. The transport
is controlled, not an R2 emulator certification. Only fixed local dummy credentials
are used. No test output/captures are committed.

| Case | Observation |
| --- | --- |
| Unchanged adapter | Missing exported types and missing generation/fence fields at compile time. First post-claim state write is rejected by the store; callback never executes. Official core swallows the exception, so runtime returns `running`, not a rejection. Generation-less release does not release the lease; generation-less heartbeat rejects. |
| Separate adapter per drive | Capturing the successful `claimRun` response in a single-use wrapper and supplying its generation to writes/heartbeat/release completes a step through the official runtime and releases the lease. No ambient mutable global ownership. |
| Takeover | After real expiry, a new wrapper claims using the **same owner string**. Old wrapper's append, state save and heartbeat reject; old release does not clear the new generation. New generation can append. This tests generation rather than relying on owner uniqueness. |
| Answer admission + process loss | A separate child admits an exact nested answer, reads it back, and SIGKILLs itself before any drive. New store reads the identical envelope. Official runtime duplicate delivery does not consume it. Exported `runWorkflow` + `createRunStoreAdapter`, after a new claim, resolve the exact native historical target and finish; inbox is consumed. |
| Approval admission + process loss | Same child-process boundary with native approval ID, boolean, feedback and metadata. Exact fields and durable step target survive and resolve once. No unsupported approval payload fields are invented. |
| Callback succeeds, checkpoint PUT gets 503, naive bridge | Callback executes once; no STEP_FINISHED checkpoint exists; core marks the run `errored` even though the failure was storage, not callback failure. No STEP_FAILED is persisted. The test demonstrates the bad behavior, not a passing guarantee. |
| Same 503, fail-closed boundary | Wrapper records the first write failure and rejects subsequent drive writes, preventing core's terminal-error save. Runtime still returns `running` because core swallows errors. Caller must additionally call `assertHealthy()`; that throws. Run remains nonterminal with no invented result. **No replay is attempted.** |

Initial exploratory assertions expected runtime rejection; actual execution showed
exception swallowing. Assertions were corrected to inspect return values,
persisted state/history and boundary error state, not to mask the behavior.
An initial approval test used an unsupported `payload`; it was corrected to the
published `ApprovalResult` contract (`approved`, `feedback`, `meta`).

## Why the public-API approach works in this bounded experiment

`boundary.ts` is a small adapter wrapper, not an engine replacement. Claim
ownership lives in one closure that permits one successful claim, and the base
adapter still validates generation and ETag conditions. It never reloads the
current lease to adopt somebody else's ownership. Reusing a runtime/store across
concurrent drives would invalidate that design; do not do so.

The existing adapter already has a durable inbox: `admit()` writes the envelope,
wait step/history position/version and receipt together before returning. It
revokes the old paused driver's lease and queues the run; resolution validates
exact content and consumes the receipt in the same object publication as the
native resolution event. The restart example only obtains that admitted envelope
via `loadPendingDelivery` and passes it to **exported** `runWorkflow`. The official
core retains its replay/version/seed validation. No private imports, copied
workflow engine, synthetic resolution event, or external-effect replay is used.

The fail-closed option intercepts **store writes**, not workflow callbacks. Its
caller-side health check is essential; trusting runtime's `running` result alone
loses the failure signal. It prevents erroneous finalization in this tested drive,
but does not magically persist a callback result that never reached storage.

## Concrete upstream gaps / smallest useful hooks

Grounded in the published source (identical to upstream 30511ad):

* `workflow-runtime/src/run-store-adapter.ts` sends `saveRunState({ state })` and
  `appendEvents({ runId, expectedNextIndex, events })` without claim context.
  `runtime-driver.ts:driveClaimedRun` obtains a claim but constructs that generic
  adapter without binding it. Heartbeat/release similarly omit generations.
  A claim-bound adapter factory or propagated opaque write fence would make
  multi-drive store reuse safe without one wrapper/runtime per invocation.
* `workflow-runtime/src/types.ts` has no `RunWriteFence`, lease generation,
  `PendingRunDelivery`, or `loadPendingDelivery`. Generation/inbox can live in a
  separately maintained **adapter**, but current official types are not the fork
  adapter's contract. Merely changing the package manifest is insufficient.
* `runtime-driver.ts` delivery duplicate paths return without driving. Stale-run
  recovery does not load an admitted envelope. Upstream sweep also preclaims
  batches then claims runs again, which is incompatible with this intentionally
  single-claim wrapper. A pending-envelope recovery hook and claim-bound drive
  entry point would avoid application-side public-core orchestration.
* `workflow-core/src/engine/run-workflow.ts:runWorkflow` catches the background
  driver rejection without surfacing it. `driveHandler` catches storage failure
  after STEP_FINISHED append and saves an `errored` state as though it were an
  application error. A typed persistence-interruption outcome (not swallowed,
  never terminalized as application failure), plus cancellation before further
  callbacks when ownership/storage fails, would remove the poison/check-health
  workaround and improve error reporting.

## Answer and limits

**An engine fork is not established as necessary:** the official exports plus a
separately maintained S3 adapter and narrowly scoped boundary can preserve claim
fencing, admitted answer/approval recovery, and nonterminal handling of this 503.
**The unchanged adapter is not a drop-in official-runtime adapter**, and this is
not proof of a complete no-fork durable execution product.

The successful-callback/failed-checkpoint case is intrinsically unresolved here.
Neither variant durably records the returned receipt. Safe automatic continuation
requires an external idempotency/reconciliation contract or a separately durable
result protocol. Blind sweep/replay would weaken guarantees and is deliberately
not tested or recommended. Nonterminal status alone is not exactly-once execution.
The poison state is in memory; a restart needs an operational quarantine or safe
external reconciliation policy before replay. That policy is **not implemented**.

Not covered: timers/schedules, general upstream sweep, multiple simultaneous
runtime drives sharing a wrapper, long-running heartbeat races, store failure on
release, every crash cut during native resolution, lost-ack/ambiguous writes,
unknown workflow versions after admission, JSON/size/scan bounds qualification,
real R2/provider behavior, Cloudflare Worker bundling, durable queue discovery,
operational authorization or availability. The S3 transport's object map remains
in the parent process during child SIGKILL: this models durable remote storage,
not a server restart. Takeover is tested directly at public store boundaries,
not as proof that stale external callbacks can be forcibly stopped.

Only experiment files and registry dependency metadata belong in this commit;
the parent task owns integration and any upstream proposal.
