# Local verification

Implementation and verification performed only in this maintained-fork worktree. No commits, publishing, cloud credentials, live cloud writes or captured telemetry files were used. Other adapters and runtime/core source/tests were not modified.

## Commands and results

- Machine `pnpm` 10.33.2; final frozen offline install succeeds with explicit shared `--store-dir /var/tmp/vibe-kanban/worktrees/.pnpm-store --cache-dir /home/vkuser/.cache/pnpm`. Existing lock resolutions preserved; only S3 dependency entries added. An initial install inherited an attempt-local HOME/store; subsequent installs used the required shared paths.
- `pnpm --filter @tanstack/workflow-store-s3 test:types`: passes.
- `pnpm --filter @tanstack/workflow-store-s3 lint`: passes without warnings.
- `pnpm --filter @tanstack/workflow-store-s3 exec vitest run --reporter=verbose`: **12 passed**, 99.55 seconds including 96.30 seconds of tests. Real-time pacing is enabled, not replaced by a zero-delay test option. One preceding combined verification command timed out after 200 seconds; isolated schedule verification and the subsequent complete verbose run passed. No tests were relaxed or omitted in the complete rerun.
- `pnpm --filter @tanstack/workflow-store-s3 build`: passes, ESM/CJS + declarations; publint reports no issues. Built JS approximately 24 kB uncompressed per format; SDK is external.
- `pnpm --filter @tanstack/workflow-runtime test:lib`: **61 passed**, five files.
- `pnpm --filter @tanstack/workflow-runtime test:types`: passes.
- `pnpm --filter @tanstack/workflow-core test:lib`: **118 passed**, 25 files.
- `pnpm exec node --check packages/workflow-store-s3/qualify-provider.mjs`: passes syntax only. Provider probe **not executed**.
- `git diff --check`: clean.

## Test evidence

`tests/store.test.ts` + `tests/transport.ts` exercise actual AWS S3 serialization/signing and HTTP calls to an ephemeral loopback server using explicit dummy credentials:

1. Concurrent create: two GETs + two conditional PUT attempts; exactly one succeeds, one 412; fresh-store idempotent load. Metrics match actual transport attempt count, sent and received entity bytes, request duration count, conflict count; bounded labels contain no sensitive strings.
2. Concurrent same-index appends: exactly one publication succeeds; one event remains; the loser receives a typed conflict. Real pacing between initial and subsequent PUT attempts is asserted.
3. Server persists PUT then drops connection: exactly GET/PUT/GET; proposed revision reconciles. 503 throttle: exactly GET/PUT, no retry/reconciliation; error-kind telemetry asserted.
4. Same-owner replacement increments generation; stale append/timer/heartbeat fail, stale release preserves replacement; incorrect next event index throws native LogConflictError.
5. Exact signal admission, conflicting duplicate envelope rejection, injected 503 before resolution publication, pending recovery through fresh runtime, one consumed native resolution and duplicate receipt retained.
6. Interruption after native resolution commit but before state save; both persisted waits already cleared; fresh runtime replays and completes with one resolution.
7. Native runtime timer and approval workflows recover/complete from fresh instances; approval native resolution occurs once.
8. Interrupted driver timer-sync call after persisted pause: timer obligation already lives in the same atomic document; fresh timer sweep completes.
9. Two-item LIST pages, keyset cursor and filters, scan bound, tombstone/read invisibility/no recreation, size bound and non-plain JSON rejection.
10. Lease expires during pacing: protected event never publishes; fresh stale discovery takes generation 2.
11. Allow schedule executes through native runtime, retains deterministic run output and does not restart its started bucket.
12. Unsupported skip policy rejects; allow bucket claim excludes competing lease; started marker prevents later reclaim.

## Not established

No live R2/provider qualification, fresh OS-process crash test, full network partition test, sustained same-key contention, skewed-clock simulation or large-history/load benchmark. The local HTTP transport models conditions and failures, not all provider behavior. No guarantee of strict server-time expiry: dispatch checks local expiry, while ETag protects replacement generations. External effects need their own idempotency and reconciliation. Bounded full-document rewrites and O(N) discovery intentionally limit scale. Only allow-overlap scheduling is supported; universal execution-store contract cases requiring skip/default overlap and unfenced administrative finalization are intentionally unsupported, not changed to pass.

See README for operational bounds, serialized JSON domain, partial multi-claim/ambiguous response behavior, retry policy, retention/deletion constraints and opt-in isolated provider probe.
