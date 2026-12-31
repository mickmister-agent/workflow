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
to fail; historical behavioral exploration uses tsx transpilation. The new s3-09
worker's entire import graph separately passes strict compilation (see below).
This is not a successful unchanged-adapter build. `boundary.ts` uses explicit `any` as an experimental structural
bridge to the adapter's additional public methods/fields; it does not imply that
upstream exports those types. A distributable adapter would need its own typed
extensions instead of importing fork-only `PendingRunDelivery`/`RunWriteFence`.

## Observed results

s3-08 full run: **9 tests passed, 0 failed**, approximately 73 seconds of tests
plus installation/typecheck. The s3-09 increment below preserves these nine probes
and adds a tenth; final full run: **10 passed, 0 failed**, approximately 105 seconds.
Tests are sequential and use real wall time, actual AWS SDK serialization/signing and loopback HTTP conditional PUTs. The transport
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

The original two successful-callback/failed-checkpoint probes remain unchanged.
The extension below supplies a bounded application reconciliation policy, not an
engine guarantee. Nonterminal status alone is not exactly-once execution.

Not covered: timers/schedules, general upstream sweep, multiple simultaneous
runtime drives sharing a wrapper, long-running heartbeat races, store failure on
release, every crash cut during native resolution, lost-ack/ambiguous writes,
unknown workflow versions after admission, JSON/size/scan bounds qualification,
real R2/provider behavior, Cloudflare Worker bundling, durable queue discovery,
operational authorization or availability. The S3 transport's object map remains
in the parent process during child SIGKILL: this models durable remote storage,
not a server restart. Takeover is tested directly at public store boundaries,
not as proof that stale external callbacks can be forcibly stopped.

## Extension: external action recovery after failed STEP_FINISHED

Read the actual s3-07 final reviewer response in `reviewer.jsonl` (the adjacent
`reviewer.md` is only its assignment). Its experiment-only approval explicitly
left restart quarantine and strict typing open.

`protected-action.ts` uses exported `StepContext.id` (observed as
`external:external-effect`, stable on recovery), qualified by run and protocol
namespace. No history parsing or synthetic step completion is used. Before the
first external request it conditionally creates an immutable S3 intent. A prior
intent permits **lookup only**, never resend. A matching positive receiver receipt
returns the prior result to the native callback so the official engine writes its
own STEP_FINISHED. Missing/failed lookup blocks. Intent PUT errors, including
ambiguous acknowledgments, block before send. A crash between intent and send can
therefore permanently sacrifice availability; that is deliberate.

The controlled receiver independently fsyncs one file containing both the effect
and its keyed receipt before responding; its keyed PUT is idempotent. Tests close
and recreate that receiver against the same directory after worker death. This is
an application/receiver atomicity and retention contract, **not** something S3 or
the workflow engine provides for arbitrary external services. The test measures
one applied effect, not just one returned callback value. No receipt is stored in
the workflow checkpoint before the injected 503.

`action-child.ts` executes the real official runtime, catches the failed step
checkpoint and deliberately attempts a subsequent protected action after
swallowing that exception. The boundary health check rejects before even creating
its intent. Worker then reports and receives SIGKILL, without orderly teardown.
A fresh process uses public `runWorkflow({ recover: true })`; receiver lookup
recovers the original result, with exactly one native STEP_FINISHED and one
applied effect. With lookup disabled, fresh recovery blocks without sending and
core unfortunately terminalizes the run as `errored`. A third fresh worker tests
the durable intent directly and again blocks; it cannot claim the terminal run.
This is durable **action quarantine**, not a new scheduler or a promise of native
nonterminal quarantine. The parent transport remains alive across worker death;
receiver disk persistence is also checked, but no machine/power-loss test is made.

The protocol and `action-contract.ts` compile with `tsc --strict` against official
exports, without casts or `any`. The compile-only fixture wires a real native
step callback into `defineWorkflowRuntime` accepting an official
`WorkflowExecutionStore`. **The unchanged fork adapter, old `any` boundary and
behavioral worker are still transpilation-only.** Their known missing-contract
compile reproduction remains. This is not a fully typed distributable S3 adapter.

Measured loopback S3 HTTP operations (includes all adapter operations and explicit
assertion reads; 404s are counted as failures alongside the single injected 503):

| Phase | GET | PUT | HTTP >=400 |
| --- | ---: | ---: | ---: |
| Initial drive + failed checkpoint + verification | 11 | 6 | 3 |
| Positive lookup recovery + verification | 12 | 6 | 0 |
| Unknown recovery + third-worker audit + verification | 15 | 6 | 0 |

The application protocol adds one GET and one conditional PUT for first intent,
then one GET per recovery/audit; no intent updates, lists or per-action journal.
Receiver traffic is one initial PUT; recovery is GET only (one for positive case,
two for unknown including audit). Output prints measured counts on each run.

Required upstream improvement remains precise: surface storage interruption as a
typed non-application outcome, stop further callbacks on failed persistence, and
preserve nonterminal recovery/quarantine rather than classifying missing external
outcomes as ordinary handler errors. Propagate claim fences through the official
store contract for a fully typed adapter. No engine hook can eliminate the need
for a reliable receiver receipt/idempotency/atomicity contract. The wrapper health
check protects only actions routed through it, not arbitrary handler side effects.
Concurrent applications must share the same immutable intent namespace and action
semantics; namespace drift, receipt expiry, malicious receivers and arbitrary
payload equivalence are unqualified. This is **not general exactly-once**.

Only experiment files belong in this commit; the parent task owns integration
and any upstream proposal.

## s3-09: native nonterminal quarantine and late authoritative receipt

Read s3-08's actual reviewer final text in `reviewer.jsonl`, not its assignment
in `reviewer.md`. Its experiment-only approval identified native terminalization
of unknown results and incomplete executable typing as remaining gaps. This new
path addresses those two gaps **in a bounded public-core experiment**, not by
claiming the old fork adapter is now compatible.

### New executable path (no bridge)

`paused-child.ts` imports only official package exports and these experiment
modules: `native-store.ts`, `paused-action.ts`, and `protected-action.ts` (the
existing HTTP receiver client/types). It does **not** import `boundary.ts`, the
extracted fork adapter, or a private engine module. All of this worker's actual
transitive TypeScript graph compiles with:

```sh
pnpm exec tsc --noEmit --strict --target es2022 --module nodenext \
  --allowImportingTsExtensions native-store.ts paused-action.ts paused-child.ts
```

No `skipLibCheck` in this compile command, and no explicit `any`, type assertions,
or compatibility casts in this graph. JSON is decoded from `unknown` with runtime
checks. Package versions, lockfile, identity assertions and all-20-source-file byte comparisons remain
unchanged. No official package is modified.

`native-store.ts` directly implements exported **core `RunStore`**, a materially
smaller contract than runtime `WorkflowExecutionStore`. Each run is an S3 object
containing state and native event history, updated with ETag conditional PUTs.
This is a small new experimental store, **not** the unchanged adapter, an engine,
a scheduler, or a typed implementation of the runtime's lease/schedule interface.
The test coordinator invokes public `runWorkflow` once per independent child;
there is no background recovery scheduler.

`paused-action.ts` returns an ordinary `ActionStatus` discriminated union from
`ctx.step('external-effect', ...)`. Missing/failed/mismatched receipts produce
`{ status: 'unresolved', key }`, not an exception. An immutable conditional S3
intent permits at most the first send; all later attempts perform lookup only.
Positive receipts must match the exact identity and `applied === 1`.

Outside that step, the handler persists a separate typed lookup result and calls
native `ctx.waitForEvent('receipt-available', { id: 'receipt-wake-N' })` when
unresolved. Each wake is followed by a **new receiver lookup** inside a new native
step. The signal payload is deliberately forged in every test and ignored. The
numbered lookup checkpoints preserve deterministic wait progression on replay;
a previously unresolved checkpoint is not retroactively rewritten. The original
action checkpoint remains unresolved in history, and the eventual positive
lookup and native `RUN_FINISHED` explain completion. No synthetic events or
manual run-state repairs are used.

An unresolved handler cannot reach `subsequent-authorized`. A deliberate direct
attempt at another protected action is also denied by a per-drive gate, restored
from the unresolved branch on replay before the attempt. No subsequent intent is
created. This only protects calls routed through this protocol: arbitrary handler
side effects and independently constructed protocol instances are not fenced.

### Actual independent-process proof

`paused-recovery.test.ts` runs **15 separate worker processes**, each ending in
real SIGKILL (the first has no report). The first receiver PUT fsyncs effect plus
receipt, then arms the transport to return 503 for the next S3 checkpoint PUT.
The store's explicit interruption callback kills that worker **inside the failed
write**, before core can terminalize it or continue the handler. This is stronger
than the earlier post-drive death cut, but still a deliberate host failure policy,
not native engine persistence-error handling. The initial durable state is
`running`, with zero events and one immutable intent; the applied effect is not
in a workflow checkpoint.

The receiver service is closed and recreated against the same fsynced directory.
A fresh worker sees an existing intent, does GET only, receives no receipt, and
writes its own native unresolved checkpoints and paused state. Further fresh
processes prove:

* No signal leaves the run paused at the original native wait.
* A wrong native target leaves persisted history unchanged.
* Missing receipt, wrong receipt identity (even with `applied: 1`), matching
  identity with `applied: 0`, and HTTP 503 lookup each advance only to another
  native pause. Forged positive signal payloads do not authorize continuation.
* Duplicate signals to each previous wait cannot resolve the new wait or change
  its history. These are rejected/no-op attempts, not a durable delivery inbox.
* A restarted receiver finally exposes the late authoritative receipt. A wake
  makes one new GET, completes a positive native lookup step, permits the later
  protected workflow branch, and reaches actual persisted `finished` status and
  exactly one `RUN_FINISHED`.
* Terminal duplicate delivery and another fresh recovery do not alter state or
  history. There is one original action `STEP_FINISHED`, one applied receiver
  effect, and one receiver PUT over the entire scenario (all seven later
  receiver requests are GETs).

Assertions preserve original run ID, workflow ID/version, input, creation time,
immutable intent bytes/ETag, and the complete append-only history prefix. They
also check no `STEP_FAILED`/`RUN_ERRORED` and no later protected step while paused.
The receiver's disk survives service restart; its HTTP server and the controlled
S3 transport live in the parent test process, not independent service processes.
This is worker-process crash recovery, not power-loss or real R2 certification.

### Measured requests

Final complete reproduction: **10 passed, 0 failed**, approximately 105 seconds
of tests plus installation and both expected-failure/strict-success typechecks.
All nine prior probes are unchanged and pass. One intermediate extra identity
assertion mistakenly JSON-decoded an intent that already contains the identity
string; it was corrected to compare the exact stored string, then the whole
suite was rerun successfully.

New scenario measured S3 operations (SDK retries disabled; failures include three
initial 404s and one injected 503):

| Phase | GET | PUT | HTTP >=400 |
| --- | ---: | ---: | ---: |
| Initial applied effect / checkpoint 503 / immediate death | 4 | 3 | 4 |
| Fresh recovery with missing receipt | 12 | 5 | 0 |
| Fresh recovery without a signal | 9 | 3 | 0 |
| Wake with missing receipt | 11 | 5 | 0 |
| Wake with wrong receipt key | 11 | 5 | 0 |
| Wake with invalid applied value | 11 | 5 | 0 |
| Wake with failed lookup | 11 | 5 | 0 |
| Wake with late positive receipt / native finish | 11 | 6 | 0 |
| **Entire scenario including wrong/duplicate/terminal attempts** | **110** | **37** | **4** |

The test logs both phase and full-scenario totals, plus every receiver request.
The protocol makes one initial intent GET and conditional PUT, one intent GET
on replay after checkpoint loss, and seven total receiver GETs (including the
initial recovery and first reconciliation lookup). No intent updates or lists.
The bounded core store deliberately performs fresh GET/CAS per native operation;
these are not optimized adapter costs or projected R2 billing.

### Public type and operational limits

The unchanged fork adapter still fails the original official-runtime typecheck
(`PendingRunDelivery`, `RunWriteFence` and claim-generation/inbox contract gaps).
The old bridge remains solely in the old executable probes. This increment does
not disguise those incompatibilities with casts or claim a successful runtime
adapter build. Instead the complete new worker is typed to an actually exported
core contract, at the cost of explicitly excluding runtime leases/discovery.

The new core store accepts only this workflow's event vocabulary, preserves
`waitingFor` but does not round-trip the optional `awaiting` array, supports only
versioned runs, and intentionally refuses deletion/unsupported events. CAS is
not callback ownership fencing. It has no lease, heartbeat, shared worker runtime,
inbox, schedule, queue, timer, compaction, or concurrent-driver qualification.
Only sequential drives of the same run are tested. Nonterminal pausing works
with **healthy persistence**; during persistence failure the explicit fail-stop
host is necessary to avoid upstream's application-error classification. This
policy is unsuitable for an in-process multi-tenant runtime without a different
isolation/interruption contract.

A receipt arriving without any later wake does not resume execution. No
availability claim is made for the intent-before-send crash cut, lost intent
acknowledgments, ambiguous receiver outcomes, stale callbacks, malicious receiver
state, receipt expiry, workflow/namespace drift, or a receipt lookup whose own
checkpoint is lost. The receiver's effect/receipt atomicity and authoritative
retention remain application obligations. This proves a safe bounded native
pause-and-reconcile workflow, **not general exactly-once or a deployable
standalone adapter**. Parent owns integration; no cloud, publication, tags, or
push are part of this increment.
