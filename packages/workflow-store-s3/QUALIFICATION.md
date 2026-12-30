# S3-03 native-process qualification evidence

## Approval and scope

Read workspace AGENTS, both prior implementer scopes, and actual final assistant text parsed from s3-01 reviewer and s3-02 implementer/reviewer JSONL. s3-02 independently **APPROVED the local increment only**. At start the four reviewed files were modified; the parent committed them as `13e8f1d` while this turn proceeded. Preserved that commit and based this increment on it. No production core/runtime/adapter coordination changes were needed.

Parent reports live R2 primitive read/list/create/race/stale-ETag probe passed and cleaned its UUID. **That is not native runtime qualification. This implementer made no cloud requests or credential lookups.**

## Maintained implementation

- `qualify-runtime.mjs`: opt-in provider entrypoint, sanitized compact results and optional exclusive private JSON capture outside source.
- `qualification/run.mjs`: fresh OS child per phase, two independent pause/answer/resume runs, actual-time timer, SIGKILL/recovery, live stale-owner takeover/resumption; exact run/input/history/pending/output assertions; owned UUID reservation and scoped verified cleanup.
- `qualification/worker.mjs`: actual built native core/runtime and S3 adapter, explicit private IPC configuration; no shared store or in-memory authority between phases. Old process's event/state/heartbeat writes reject and release cannot change replacement.
- `qualification/metrics.mjs`: compact bounded adapter meter collection plus actual HTTP instrumentation for admin reservation/LIST/DELETE. All attempts/entity bytes/errors counted including failed requests and cleanup. No sensitive labels, URLs, headers, credentials, errors or trace context retained. Turn latency includes process startup, IPC and pacing; total includes expiry waits and cleanup. The killed drive has its pre-kill metric snapshot, not a fabricated successful result/turn duration.
- Local tests use real SDK signing/HTTP against controlled loopback S3, both provider/no-fault and fault modes. Fault mode loses committed admission acknowledgments and rejects resolution publication once for each original run. Full original events and exact pending envelopes survive; fresh child sweeps finish. Another attempt's sentinel survives all cleanup. Safety tests reject missing consent, HTTP, credential-bearing URLs, wrong prefixes, in-source/existing capture paths; verify external capture mode 0600.

Only a new local test transport DELETE branch was needed. Adapter request/retry/coordination behavior is unchanged. Default complete-document 1 MiB, full rewrites, bounded scans, O(recovery turns × namespace size), allow-only schedule overlap, no exactly-once effects/server-time leases remain explicit in README and compact results.

## Commands and results

All commands used machine `pnpm` (repository pin 10.33.2 preserved), no dependency installs or lockfile changes.

```sh
pnpm --filter @tanstack/workflow-core --filter @tanstack/workflow-runtime --filter @tanstack/workflow-store-s3 build
pnpm --filter @tanstack/workflow-core --filter @tanstack/workflow-runtime --filter @tanstack/workflow-store-s3 exec vitest run
pnpm --filter @tanstack/workflow-core --filter @tanstack/workflow-runtime --filter @tanstack/workflow-store-s3 test:types
pnpm --filter @tanstack/workflow-core --filter @tanstack/workflow-runtime --filter @tanstack/workflow-store-s3 lint
pnpm --filter @tanstack/workflow-store-s3 exec vitest run --reporter=verbose
node --check packages/workflow-store-s3/qualify-runtime.mjs
node --check packages/workflow-store-s3/qualification/run.mjs
node --check packages/workflow-store-s3/qualification/worker.mjs
git diff --check
```

- Core **123/123**, runtime **61/61** passed in the complete three-package run.
- Final S3 **23/23**, three files, **237.12s**. Original 19 adapter regressions all retained. Two process harness modes and two safety tests added.
- Three-package types/lint passed. Three-package ESM/CJS/declaration builds and publint passed; nonfatal plugin-timing diagnostics.
- Exact final process harness accounting matched independently observed transport attempts, entity bytes and errors (including expected 404s). No assertions relaxed:

| Loopback scenario                                       | Attempts | Entity bytes, sent + received | Request errors | Scenario latency before cleanup |
| ------------------------------------------------------- | -------: | ----------------------------: | -------------: | ------------------------------: |
| Provider path, no injected fault                        |      293 |                        341005 |              5 |                     113140.03ms |
| Controlled lost acknowledgment + interrupted resolution |      332 |                        401831 |              9 |                     121299.34ms |

A final process-only rerun after moving SIGKILL immediately to the quiescent metric barrier also passed **2/2**, 301.12s: unchanged exact attempts/bytes/errors, no-fault latency 149094.60ms and fault latency 146828.85ms. Killing before inspection avoids allowing an extra heartbeat while the doomed process is being inspected.

Attempts/bytes/errors include admin reservation and final verified cleanup. The table's latency is the returned pre-finally value in the local test; provider output replaces it with the observer's total **including cleanup**. Per-turn latency is recorded individually. Byte totals may vary with serialization timing/provider XML. These are measurements, not hardcoded budgets or a provider invoice.

Earlier local iterations failed: initial child IPC lifetime caused a test timeout; a retained IPC listener fixed it. Then cleanup deleted while paginating the offset-style local transport, skipping two keys; collecting the complete owned-key list before deleting fixed it. A later iteration added lost-ack faults, no-fault coverage, end-of-cleanup verification and exact accounting; final complete S3 suite passed. Initial JS-import type errors were fixed by explicit qualification API declarations (not disabling package type checks).

## Exact provider command for parent

Privately load only the existing `S3_QUALIFY_ENDPOINT`, `S3_QUALIFY_BUCKET`, `S3_QUALIFY_ACCESS_KEY_ID`, `S3_QUALIFY_SECRET_ACCESS_KEY` environment variables. No command-line credential arguments. Create a private capture parent directory outside source, then from repository root:

```sh
pnpm --filter @tanstack/workflow-core --filter @tanstack/workflow-runtime --filter @tanstack/workflow-store-s3 build
S3_QUALIFY_WRITE=I_ACCEPT_ISOLATED_TEST_WRITES \
S3_QUALIFY_PREFIX=qualification/s3-03-parent/ \
S3_QUALIFY_CAPTURE_PATH=/absolute/private/path/s3-03-runtime.json \
pnpm --filter @tanstack/workflow-store-s3 qualify:runtime
```

Capture path must not already exist. HTTPS required. An invocation owns only a new UUID subtree, never all of `qualification/s3-03-parent/`. Output retains attempt UUID and cleanup status. Cleanup errors fail qualification; SIGKILL of the parent/provider outage can leave that UUID subtree for operator investigation. If reservation itself loses acknowledgment, cleanup deliberately does not assume ownership: reconcile that single UUID, never delete another attempt. Do not put captures in Git or upload them as Actions artifacts. Preserve compact results privately.

## Outstanding guarantees

Parent must execute the live provider command; there is **no live R2 runtime pass from this turn**. Even a pass proves only the stated bounded cases, not sustained heartbeat contention/per-key rate policy, full network partitions, substantial clock skew, huge histories/namespaces, schedule materialization, production IAM/retention or offline migration. Provider mode fails on unexpected throttle/storage errors rather than retrying whole workflows. One MiB full-document limits and allow-only schedule overlap are unchanged. Missing checkpoints can replay callbacks; independent external-effect idempotency/reconciliation is still required. No exactly-once effects or server-enforced lease expiration promised.
