# Opt-in standalone provider qualification

Private, maintained TypeScript harness for candidate `5763151`, using the compiled
`@candidate/workflow-store-s3` export and **official npm core 0.0.5/runtime 0.0.4**.
No fork imports, runtime patches, production code changes or additional packages.
Isolation, IPC, accounting and discover-before-delete patterns derive from the
historical qualification at `75ba01c`; that package is not a runtime dependency.
This is not a drop-in runtime/scheduler or production qualification.

## Parent-only provider command

Agents must **not** load credentials or run this against a provider. Parent must
review source/build first, then supply configuration through its existing Varlock
schema/session (not command-line arguments). Do not use a shell with tracing.

From `standalone/workflow-store-s3`, using machine pnpm 10.33.2:

```sh
CI=true pnpm install --ignore-workspace --frozen-lockfile --ignore-scripts
pnpm run typecheck
pnpm run qualification:build
# Parent only, inside the reviewed Varlock environment:
pnpm run qualify:provider
```

The final command is exactly `node qualification-dist/qualification/cli.js`.
Do not run it with missing or placeholder credentials. The required environment:

| Variable | Contract |
| --- | --- |
| `S3_QUALIFY_WRITE` | Exactly `I_ACCEPT_ISOLATED_TEST_WRITES` |
| `S3_QUALIFY_ENDPOINT` | Private provider endpoint, HTTPS origin only; no userinfo, query, fragment or path |
| `S3_QUALIFY_BUCKET` | Existing private disposable test bucket; no bucket creation or ACL changes |
| `S3_QUALIFY_PREFIX` | Exactly `qualification/<isolated-name>/`, name 1–64 ASCII alphanumeric/underscore/hyphen |
| `S3_QUALIFY_ACCESS_KEY_ID` | Scoped private test credential |
| `S3_QUALIFY_SECRET_ACCESS_KEY` | Scoped private test credential |
| `S3_QUALIFY_SESSION_TOKEN` | Optional temporary credential token |
| `S3_QUALIFY_CAPTURE_PATH` | Required absolute, nonexistent JSON file outside this source repository |

Parent must verify bucket privacy, least privilege, consent, no lifecycle deletion,
and no independent writers. The harness cannot determine bucket access policy.
Private does not imply an RFC1918 endpoint: an authenticated HTTPS R2 endpoint is
valid. SDK credentials are explicit; ambient AWS credential resolution is unused.
No secrets in argv, stdout, stderr, JSON captures or SDK exceptions. Child env is
restricted to PATH and optional NODE_EXTRA_CA_CERTS (for controlled TLS tests);
configuration travels over IPC. Raw SDK/assertion errors and payloads are suppressed.
No exporter or tracing backend is configured. Do not publish captures as artifacts.

## What the provider command does

* Creates a random UUID child scope and reserves `owner` with `If-None-Match: *`.
  A second identical create must fail with HTTP 412. Reservation failure or an
  ambiguous reservation acknowledgment grants **no cleanup authority**. A committed
  reservation with a lost response is left untouched: no retry, read, list or delete.
  Its failed report has `cleanupSucceeded: false` and
  `cleanupStatus: "unverified-no-authority"`; the parent must treat residue as unknown.
* Uses separate compiled OS processes for creation, native `claimSingleRun`
  drives, exact admission, inspection and recovery. Early answers are rejected;
  identical answers/approvals are duplicate-safe; changed answer envelopes reject.
  Exact nested answer and approval output, history prefix, original input and
  creation time, one native resolution/finish, and empty pending inbox are checked.
* SIGKILLs a quiescent native drive after its first durable step and before the
  second checkpoint. Waits for actual wall-clock lease expiry, recovers in a fresh
  process and verifies the immutable prefix and exactly two finished steps.
* Leaves a stale process alive, denies a live competing claim, waits for real
  expiry, starts two competing claim processes, requires exactly one winner and a
  new generation. Losing claims must specifically report a native not-claimable
  ownership result or an adapter conditional-write conflict; arbitrary worker
  failures, SDK errors and timeouts fail qualification instead. Stale append,
  state, timer, heartbeat and protected work deny;
  stale release must leave the replacement unchanged. Final release is accounted.
* Persists a native timer, explicitly admits one due timer, drives to completion.
  There is no synthetic future clock, automatic sweep or continuous timer driver.
* Drives one gated long-turn step with compiled `claimSingleRun` opt-in renewal
  (15-second lease, 3-second renewal interval). Uses real time, waits beyond the
  original expiry, inspects a still-running run with the same owner/generation and
  a renewed, still-live expiry, then requires explicit denial of an independent
  competing claim before allowing the callback to finish. Verifies exact output,
  one step/finish, history prefix and released lease. No manual heartbeat or extra
  discovery is used. Slow storage/queued writes can still expire and fail the run.
* Runs **one** bounded run discovery and verifies exactly its six owned runs.
* Kills/reaps remaining children before cleanup. Fully discovers only the reserved
  UUID subtree, validates every key/token and all bounds, then deletes discovered
  keys once, marker last. Any discovery anomaly prevents **all** deletion. Any
  DELETE failure stops cleanup, without retry. Final list must be empty and not
  truncated. No base-prefix scans, bucket-wide scans or sibling cleanup.

Cleanup failure makes the command fail even if scenarios passed. Only a final
empty, non-truncated scoped list after authorized cleanup sets
`cleanupSucceeded: true` and `cleanupStatus: "verified-empty"`. Authorized cleanup
that fails remains `unverified-cleanup-failed`; absence of confirmed reservation
remains `unverified-no-authority`, even if the failed PUT may not have committed.
Reports include
attempt UUID, cleanup result, per-turn actual OTel transport attempts/entity bytes,
errors and duration aggregates, admin reservation/list/delete metrics, process-turn
and end-to-end latency, limits and gaps. Initial 404s, intentional marker 412 and
claim conflicts are included in error counts: errors are not automatically evidence
of provider malfunction. Lease/claim race outcome changes can vary totals.

The overall scenario deadline latches a failure even without active children;
no later scenario success can override it. Before killing active children it sets
`interruptedMetricsMayBeIncomplete`, as does the per-child timeout. The local-only
fault hook can trigger that same deadline handler; provider argv/environment cannot
alter the handler or shorten limits.

`interruptedMetricsMayBeIncomplete` marks unexpected forced termination: HTTP work
in flight at a forced kill cannot be reliably reconstructed from a dead worker.
The deliberate checkpoint SIGKILL is quiescent, after a flushed metric snapshot.
Ready snapshots are replaced, not added to final snapshots. Admin is independently
instrumented at the actual HTTP handler, including body completion/transport errors.
Bytes exclude headers, signatures and TLS framing; these are **not billing estimates**.
Metric labels are bounded/allowlisted; no endpoint, bucket, key, payload or identity.
The OTel API sink records count/sum/min/max, not percentile samples or backend spans.

## Hard bounds (not a target spend)

* Six run documents plus reservation, default **1 MiB/document**, full rewrites.
* Persisted minimum PUT spacing **1,100 ms**; no provider-wide limiter guarantee.
* **16** objects maximum per adapter discovery; timer and run discovery each run
  once. SDK pagination may require multiple list requests; no redundant sweep.
* At most **45** worker processes/turns, **180 actual HTTP attempts per child**,
  **100 admin attempts**, hence a conservative absolute ceiling of **8,200 HTTP
  attempts**. Normal controlled run is about 280 attempts, not thousands. Each
  child has its own budget; failure stops scenario progress, never retries a turn.
* **10 seconds** per HTTP attempt (including body abort), **90 seconds** per child,
  **10 minutes** scenario deadline. Cleanup has its separate bounded admin budget;
  worst-case cleanup can add up to 100 × 10 seconds. No provider-wide hard deadline
  or promise of cost from elapsed time. Parent should independently cap spend.
* Cleanup: at most **32 pages**, **32 keys**, repeated-token rejection, no delete
  before complete discovery. MaxKeys is bounded; provider pages are not assumed
  to be full. No mutation retries, including SDK redirects/region retry.

## Local-only verification

```sh
pnpm run qualification:test
pnpm test
bash consumer.sh
```

Eleven compiled tests cover consent/capture safety, the complete fresh-process
scenario with **locally injected** lost admission acknowledgment and failed native
resolution, exact OTel versus HTTP accounting, truncated/escaping/repeating/oversize
cleanup discovery, sanitized post-reservation failure capture, no destructive retry,
committed/lost reservation acknowledgment with untouched residue and no authority,
overall deadline kills and final captures (including a deadline after all scenarios),
and rejection of arbitrary transport failures as competing-claim evidence.
The long-turn's final metrics replace its ready snapshot; full injected-run and
successful CLI accounting match actual HTTP attempts, entity bytes and errors,
including admin reservation and verified cleanup.
They also cover **the actual provider CLI** against an
ephemeral controlled HTTPS loopback proxy (private CA), both success and failure.
No environment bypass for HTTP, shortened leases, faults or TLS verification is
provided by the provider CLI. Temp keys/certificates/captures are owned and removed.

The complete six-run injected local scenario measured **287 attempts, 71,781 sent
entity bytes, 196,739 received entity bytes, 10 errors** with long-turn renewal.
Current totals are logged by the test. Values vary with timestamps,
ETags, lease/claim races and process timing; tests assert actual accounting equality,
not those fixed totals. Controlled injected failures are labeled
`controlled-local-injected`; CLI output is labeled `provider`, even when its endpoint
is the separately controlled local TLS fixture. A passing local test is not provider
qualification. Failures before execution emit only a generic sanitized message.

## Explicit gaps

Late authoritative receipt recovery remains the existing application-specific
standalone **local** test: three fresh compiled workers, one receiver PUT, three GETs,
one effect, forged wake cannot authorize. It is not copied into this provider
command: doing so would need a second independently authorized receiver and intent
namespace, neither part of this consent contract. No exactly-once external effects,
receiver durability/atomicity, all crash cuts, cross-host failure, clock skew,
sustained throttling/partition, broad schedules, continuous heartbeats, malicious
schema/writer, Cloudflare Worker deployment, or OTel exporter qualification is
claimed. Artificial admission/resolution faults run only locally; a live provider
run does not manufacture those faults or claim to have observed ambiguous acks.
Conditional conflicts may arise naturally but are not guaranteed simultaneous by
OS scheduling. UUID isolation and trusted provider listing are prerequisites.

No provider run was performed by the implementing agent. Parent reviews and runs
under Varlock; do not tag, push, publish or commit private captures/credentials.
