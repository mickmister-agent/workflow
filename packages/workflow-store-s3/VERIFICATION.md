# Local verification — S3 reviewer corrections

S3-03 follow-up: maintained OS-process harness, exact local accounting, opt-in provider command and remaining live guarantees are recorded in [QUALIFICATION.md](./QUALIFICATION.md). The s3-02 evidence below remains historical; s3-03 does not claim a live R2 runtime pass.

## Scope and reproduction

Read workspace `../../AGENTS.md`, s3-01 implementer scope, and the actual final assistant text in `../s3-01/reviewer.jsonl` using Node JSON parsing (not tool/thinking records). The workspace's referenced `vibe-kanban-vscode-web/AGENTS.md` is absent. Parent remains planner/second reviewer.

Before edits, ran both retained original-source bundles with Node:

```sh
node /tmp/s3-review-obyEMR/probe.mjs
node /tmp/s3-review-obyEMR/starve.mjs
```

Both findings reproduced: successful effect + 503 checkpoint produced terminal `errored`/SlowDown with empty persisted history, and fresh sweep recovered nothing; two fresh sweeps repeatedly recovered `a,a`, leaving `b` queued. These bundles embed the original code and are baseline reproductions, not post-fix tests. Current-source regressions live in the repository tests below.

No commit or publish command, live credentials, cloud writes, or Git captures were used by this implementer. During execution HEAD was externally advanced to `4a21de8` (which includes initial corrections); it was preserved. All commands used machine `/usr/local/bin/pnpm` 10.33.2. Repository package-manager pin is unchanged. No install/store configuration changes were made in this correction pass.

## Changes and semantics

- `packages/workflow-core/src/engine/run-workflow.ts`: drive-local guard around storage calls made by handler primitives. Any storage rejection latches interruption, preventing fallback terminal error/success state even if application code catches/replaces it, or abort coincides. Subsequent `ctx.step` rejects before starting its callback. This is deliberately provider-independent, including ordinary log conflict and pause-state read/write failure; application callback errors still follow existing terminal/retry behavior. No new exported API or persistent status.
- `src/index.ts`: stale selection sorts durable `updatedAt asc, runId asc`, like Postgres's ordering. Stale claims publish a timestamp beyond the observed eligible maximum, handling fixed sweep `now` and equal/future timestamps. Same-owner claims and state saves preserve that watermark. Rotation is in the same per-run CAS, not process memory or an extra service. Postgres source comparison only; no Postgres service test.
- `tests/transport.ts`: deterministic checkpoint-vs-heartbeat conditional races in both winning orders; 412 injection; committed-write/lost-response plus failed reconciliation GET; transport disconnect counted as failed attempt with status 0.
- `README.md`: pending/interrupted outcome, external-effect replay risk, durable authority, fairness, and complete discovery economics clarified.

A nonterminal runtime `kind: 'running'` is a pending outcome, not proof the external effect failed or completed. Cleanup/heartbeat failures can instead reject the request. Fresh recovery uses durable history: committed checkpoints skip callbacks; missing checkpoints may execute them again. Tests use an independent idempotency-keyed mock external service where appropriate. No exactly-once effect guarantee or blind in-drive effect retry was added. Applications must make effects idempotent/reconcilable or stop automatic workers and reconcile before resuming. Arbitrary user side effects outside `ctx.step` cannot be blocked.

The native core change affects all stores: a storage rejection inside handler primitives no longer becomes a durable application error. This is intentional, including nontransient storage/size errors (which need operator repair), and is not a claim that every rejected operation is automatically recoverable. Existing iterator behavior still suppresses interrupted drive errors; no new reliable error-notification API is claimed.

## Final commands and results

```sh
pnpm --filter @tanstack/workflow-core --filter @tanstack/workflow-runtime --filter @tanstack/workflow-store-s3 exec vitest run
pnpm --filter @tanstack/workflow-core --filter @tanstack/workflow-runtime --filter @tanstack/workflow-store-s3 test:types
pnpm --filter @tanstack/workflow-core --filter @tanstack/workflow-runtime --filter @tanstack/workflow-store-s3 lint
pnpm --filter @tanstack/workflow-core --filter @tanstack/workflow-runtime --filter @tanstack/workflow-store-s3 build
pnpm exec node --check packages/workflow-store-s3/qualify-provider.mjs
git diff --check
```

Final complete run:

- Core: **123/123**, 25 files, 14.17 seconds.
- Runtime: **61/61**, five files, 4.22 seconds.
- S3: **19/19**, one file, 170.10 seconds (166.48 seconds tests), real pacing enabled. No omitted/skipped tests in this complete run.
- All three packages: types and lint pass; ESM/CJS/declaration builds and publint pass. Build emits non-fatal plugin-timing diagnostics.
- Provider probe syntax passes; live provider probe **not executed**.
- Whitespace diff check passes.

Earlier targeted runs exposed a test-server ordering bug (resolving both PUT waiters together did not determine the winner) and then an expected-count arithmetic error (27 GETs, not 28). The server now resumes the loser only after the winner publishes, and both actual winner assertions and exact final request counts pass. Initial core lint false-positive on closure-mutated scalar was corrected by an explicit mutable guard record. No production conditions, pacing, existing tests or contract assertions were relaxed.

## Exact complete request totals

Assertions use the real AWS SDK serializer/signer/HTTP handler against loopback S3 with explicit dummy credentials. Request telemetry attempts are compared with transport-observed attempts, including rejected requests and lost-response PUTs. Table excludes fixture setup and explicit post-turn inspection unless noted. GET here excludes LIST; `failed` includes missing-object 404, injected 412/503 and dropped responses (status 0), not just application errors.

| Scenario                                                     | Complete start drive GET / LIST / PUT / failed | Fresh sweep GET / LIST / PUT / failed |
| ------------------------------------------------------------ | ---------------------------------------------- | ------------------------------------- |
| Step checkpoint 503                                          | 9 / 0 / 5 / 2                                  | 14 / 1 / 7 / 0                        |
| Step checkpoint 412                                          | 9 / 0 / 5 / 2                                  | 14 / 1 / 7 / 0                        |
| Checkpoint commits, response lost, reconciliation GET fails  | 10 / 0 / 5 / 3                                 | 13 / 1 / 6 / 0                        |
| Checkpoint commits, response lost, exact revision reconciles | 12 / 0 / 7 / 2                                 | 1 / 1 / 0 / 0 (empty recovery)        |

503/412 cases invoke callback twice across separate drives but independent idempotent service applies the effect once. Ambiguous-commit and reconciled-lost-ack cases invoke callback once; fresh history contains exactly one `STEP_FINISHED`. No terminal error is persisted for the storage interruptions.

Fairness test seeds `a` running at incompatible v1, `b` queued, registers only v2, and reuses a fixed `now` across fresh instances with equal initial updated timestamps:

- First fresh sweep, one recovery slot: `a/running`; **9 GET + 1 LIST + 3 PUT**, no failed requests.
- Second fresh sweep, two recovery slots: `b/completed`, then `a/running`; **21 GET + 2 LIST + 9 PUT**, no failed requests. Failed-to-progress incompatible turns are included, not discarded as fixture overhead.

Deterministic concurrent heartbeat/step-checkpoint test, including its inspection GETs, whole start drive and fresh sweep:

- Checkpoint wins: **16 GET + 1 LIST + 8 PUT**, two failed requests (initial 404 + losing 412). Callback not replayed.
- Heartbeat wins: **27 GET + 1 LIST + 13 PUT**, two failed requests. Nonterminal interrupted drive recovers via fresh runtime; missing checkpoint callback may replay.

Core-only additions cover propagated, swallowed, wrapped and abort-coincident checkpoint storage failures, preventing terminal fallback and a later step effect; pause-state save failure also stays nonterminal. Existing 118 core and 61 runtime tests remain green. This is regression qualification for the narrow core behavior, not exhaustive qualification of every adapter.

Existing S3 tests also retain conditional create/append races, exact sent/received entity-byte telemetry and bounded labels, stale generation fencing, expired paced writes, exact pending signal/approval consumption, interrupted resolution recovery, atomic timer obligations, schedules, pagination, scan/size bounds and deletion tombstones.

## Cost model and limits

Every claim discovery call scans its full bounded namespace: LIST pagination plus N GETs before selecting. Runtime recovery calls it once per turn, including incompatible/nonprogressing turns and possibly a final empty scan. Discovery therefore costs **O(recovery turns × namespace size)**, not one scan per sweep. Timer/schedule loops similarly rescan per turn. Point reads, claim/reclaim, state/history publications, cleanup and response inspection add the measured requests above. Full JSON rewrites amplify bytes; request duration excludes pacing and is not end-to-end turn latency. Metrics are not provider invoices or operation-level failure metrics.

Not established: live R2/provider conditional/error/rate-limit behavior, fresh OS-process crash, full network partition, sustained heartbeat load, substantial clock/network skew, large-history/namespace economics, or all-adapter storage-failure integration. The local server enforces conditional writes and selected faults but does not enforce R2's sustained one-write/second policy. CAS/generation remain durable authority; local expiry is not server-time expiry. Claims can partially publish before a later conflict. Fairness assumes successful storage turns and bounded namespace discovery, not a globally atomic queue snapshot. No scheduling service or relaxed correctness was introduced.

Only allow-overlap schedules and bounded JSON documents/namespaces remain supported. No universal contract pass is claimed for unsupported skip/administrative operations. No automatic migration, compaction, safe effect reconciliation service, strict real-time lease guarantee, or exactly-once external effect was implemented. See README for operational bounds and opt-in isolated provider qualification.
