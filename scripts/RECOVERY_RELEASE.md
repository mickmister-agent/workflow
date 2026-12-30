# Maintained recovery package release

The next **unpublished candidate** uses `mickmister-agent/workflow`, lightweight
tag `recovery-0.0.6-recovery.4`. This is a GitHub Release of ordinary archives,
not npm publication. The approved implementation base is
`75ba01cd055e3f0b26a082271e3b8576b9fc9f48`; release preparation changes packaging
and qualification only, not runtime semantics. All four archives must come from
one exact clean source commit:

| Package | Candidate version / archive |
| --- | --- |
| core | `workflow-core-0.0.5-recovery.4.tgz` |
| runtime | `workflow-runtime-0.0.4-recovery.4.tgz` |
| Postgres | `workflow-store-drizzle-postgres-0.0.6-recovery.4.tgz` |
| S3 | `workflow-store-s3-0.0.1-recovery.4.tgz` |

The already-published `.3` release is immutable: preserve its tag, assets, manifest
and existing consumers. In particular, core 0.0.5 from `.3` must never be replaced
with changed core bytes. Both adapters depend on the new core/runtime only, never
each other. `workspace:*` remains the source dependency policy; ordinary pnpm pack
rewrites it to exact versions. No public registry, npm credentials, upstream
release workflow or Changesets publishing configuration is changed.

`workflow_dispatch` runs hosted qualification without a publication credential.
A matching owned tag runs the same checks before a separate publication job.
Do not use this workflow to publish the TanStack namespace. Upstream release.yml
is unchanged. Check actual native results before accepting qualification.

The scripts run existing core/runtime/store tests (store serially), types, builds,
publint, documentation and workspace consistency checks. Test stdout/stderr is
kept under `$RUNNER_TEMP/recovery-private`, not in Actions artifacts or console
payloads. Native PostgreSQL uses Ubuntu packages and an isolated runner-user
cluster/socket; its actual server version is printed. No cloud/Fly secrets or
Docker are needed. The fresh consumer installs exactly the four local archives,
overrides all four logical names, repeats installation with a frozen lock, checks
nested realpaths/versions and executes compiled ESM and CJS. A separate worker
uses the real S3 SDK with dummy credentials and loopback HTTP only: pause,
committed signal admission with lost ACK, fresh runtime sweep, original history,
one checkpoint/resolution, duplicate and shared core error identity are checked.
No cloud credentials or live endpoint are used. The existing Postgres worker
still executes compiled ESM in separate OS processes. Package-owned SQL 0000/0001/0002 is applied
from the installed archive. The release manifest checks every tracked package-owned shipped source, migration,
document and S3 qualification harness file against exact source, plus SHA256/SRI,
versions and dependency closure. S3 includes QUALIFICATION.md and VERIFICATION.md.
Compiled outputs are built by CI from the guarded clean source before packing;
manifest source-file checks are not an independent reproducible-build proof.

For signal and approval the proof kills the receiving process after native durable
admission but before ACK, after native resolution commit but before append ACK,
and after an effect checkpoint commit but before append ACK. A new process uses
native sweep after the dead worker's lease expires; a third reads full output,
feedback/metadata and history, retries the duplicate, and verifies one resolution
and one checkpointed effect. The effect counter has no uniqueness constraint that
could mask replay. This is package-release qualification, not full hosted task
graph, human ingress, original Pi-session restoration, or external exactly-once
side effects. Existing adapter tests use PGlite, distinct from the native proof.

Only archives and manifest.json cross jobs as an Actions artifact. After the
always-run owned PostgreSQL fast/clean shutdown, `retain-recovery-evidence.ts`
always seals private evidence, including failed checks. Parent supplies exactly
one secret `RECOVERY_EVIDENCE_UPLOAD_URL`: short-lived HTTPS presigned create-only
PUT for one private object. No AWS account credentials, read/list permissions or
publication token are supplied. Missing capability blocks retention/qualification.

The private `recovery-private-v1` container is gzip-compressed JSON with exact
source commit, actual GITHUB_RUN_ID/RUN_ATTEMPT/JOB, qualification status, shutdown
classification, and per-file relative path, byte length, SHA256 and base64 bytes.
Only owned `recovery-private` and `recovery-native-postgres` roots are captured;
symlinks, hardlinked files, unowned paths and node_modules are refused. Raw DB is
included only after an explicit matching clean-stop record with no postmaster PID;
otherwise logs/metadata are retained and qualification is blocked. Native consumer
private observation files contain actual run/event envelopes, pending delivery
and effect/resolution counts per case/mode, including available failure readback.
SIGKILL processes cannot run finally; subsequent recovery/read observations and
stopped raw DB provide their durable facts. No payload is printed.

The locally sealed file and transfer-intent metadata are outside capture roots in
`$RUNNER_TEMP/recovery-evidence-operation`, mode 0700 (files 0600). Upload uses
built-in fetch once, Content-Type application/gzip and If-None-Match *, no redirect
or retry. Intent is persisted before PUT. Disconnect, timeout, HTTP failure or
unknown effect stops with reconciliation-needed, never re-PUT; a repeated local
invocation refuses the existing operation directory. An acknowledged PUT still
requires parent exact-private-object readback and identity/file-hash checks.
Every new hosted verification intent needs a fresh object/capability; parent must
not replay a job with an uncertain previous transfer. The URL is neither logged
nor stored in capture/operation files. Do not provide it to install/test steps.
Raw evidence must never become a build manifest or public artifact.

Publication checks the live remote tag commit. Annotated tags are refused. It
creates one draft, uploads each asset once, downloads and hashes every asset,
then publishes and reads back. Initial authenticated paginated listing is only
for read-only reconciliation. One `gh api --method POST` creates the draft with
raw string fields tag_name/target_commitish/name/body and typed boolean draft=true.
Its JSON response supplies the authoritative positive safe integer ID; exact
tag/source/name, draft=true and empty assets are required before by-ID readback
and separate empty-asset verification. No after-create listing or by-tag REST
lookup is used. The retained ID binds subsequent REST reads. Distinct fixed stages
`create-response-validation`, `created-ID-readback` and
`created-assets-verification` expose no subprocess output or raw response. Only
a validated compact release-ID receipt is printed.

`gh release download <tag>` and `gh release edit <tag> --draft=false` still rely
on the CLI's authenticated draft resolution. Local CLI help documents tagged
downloads and draft publication (including the edit example), but does not prove
draft-download behavior on the hosted CLI. The controlled fake regression models
these operations; actual hosted draft upload/download/edit and final immutable
asset readback remain required. No local test is new native qualification.
Run dependency-free tooling checks with Node 22.23.5 under `vd-disposable run`:
`node --experimental-strip-types scripts/release-recovery.ts selftest`,
`node --experimental-strip-types scripts/release-recovery.test.ts`, and
`node --experimental-strip-types scripts/retain-recovery-evidence.test.ts`.

Preserve failed draft 494078163 and tag `recovery-0.0.6-recovery.1` at source
9033680964374376f2b2116bc0f369a742ddf972. Also preserve empty draft 494092999
and tag `recovery-0.0.6-recovery.2` at source
797c1d574a086d217d7a9aca6f203d8f6b14da48. The second run stopped at the broad
created-draft-discovery stage; the exact failed read/assert is unknown, not
explained by the earlier by-tag defect. Do not replay either publication.
The fresh correction still requires hosted/native qualification, private readback
and actual immutable publication proof; local synthetic tests do not supply it.
Never use `--clobber`, move a tag, or retry an uncertain write. A later run with
an existing release reconciles read-only: only
an already-published exact complete match succeeds; incomplete/conflicting drafts
fail closed and require investigation by the parent. The workflow cannot prevent
an administrator changing repository objects outside this path. Enable GitHub
immutable releases for repository-level enforcement; script refusal is not an
administrative security boundary.

Consumers must pin/override `@tanstack/workflow-core`,
`@tanstack/workflow-runtime`, `@tanstack/workflow-store-drizzle-postgres`, and
`@tanstack/workflow-store-s3` to
the exact downloaded archives verified against the release manifest and retain
the generated lockfile/integrity. Do not install just the store and allow npm to
resolve upstream siblings. Rollout requires paired runtime/store with old workers
drained; see the packaged DELIVERY_RECOVERY.md and SCHEMA_MIGRATIONS.md. Legacy
lost payloads are unrecoverable. No custom scheduler/replay engine is introduced.

## Parent release procedure and adoption (not performed here)

1. Integrate/review the candidate commit and record the final 40-character source
   SHA (integration changes the release identity). Confirm a clean tracked tree,
   the four versions above, Node `22.23.5`, pnpm `10.33.2`, and an unused `.4` tag
   and release identity. Never retarget an existing tag or reuse published bytes.
2. Dispatch `recovery-release.yml` at that exact source first, without a tag.
   Supply a fresh private create-only `RECOVERY_EVIDENCE_UPLOAD_URL` for this intent.
   The staged workflow guards identity, installs frozen, tests/types/builds/lints/
   publints all four packages, runs tooling regressions, assembles, then installs
   and exercises the four compiled archives and native Postgres crash cases.
   Check actual private evidence and exact-object retention readback; no telemetry,
   traces, raw logs or DB may be uploaded as GitHub artifacts. Dispatch does not
   publish. An uncertain retention PUT is not retry authorization.
3. After acceptance, parent alone creates the lightweight tag
   `recovery-0.0.6-recovery.4` at that exact SHA and pushes it. This starts a *new*
   qualification intent requiring a fresh retention capability, then the separate
   publication job downloads only archives/manifest. It verifies exact source,
   tag and closure before the existing one-shot draft/upload/download/publish
   sequence. Investigate every uncertain effect read-only; never rerun a failed
   draft, use `--clobber`, delete assets, or move tags. If `.4` has acquired an
   uncertain/conflicting identity, prepare a new distinct candidate instead.
4. Read back the published release ID, exact tag/source, all five assets,
   SHA256/SRI and source-bound manifest independently. Local tests and the dispatch
   are not publication proof. No hashes/URLs here claim these assets exist yet.
5. Only after publication, update the existing consumer
   `gh-agentic-workflows/experiments/remote-composition-protocol`: it currently pins
   `.3` core/runtime/Postgres in package.json **and** pnpm-workspace.yaml overrides.
   Change those together to the `.4` filenames above and add S3 in both locations,
   under `https://github.com/mickmister-agent/workflow/releases/download/recovery-0.0.6-recovery.4/`.
   Preserve its own pnpm `12.18.0` pin and exotic-subdependency policy; do not
   substitute workspace links or historical vendor archives. Regenerate and retain
   its lock with machine pnpm, then run frozen install. Update its adoption verifier
   version/hash/source/manifest pins and four-name nested-resolution checks and
   README together. Requalify typecheck, protocol, native runner, factories and
   lifecycle contracts using its existing private evidence/cleanup workflow. This
   worktree does not modify that consumer or declare it adopted.

### Remaining blockers / boundaries

Hosted native Postgres qualification, private evidence transfer/readback,
repository immutable-release enforcement, draft CLI behavior and actual final
publication/readback remain parent responsibilities. The local archive S3 fixture
is not a provider test; live R2 qualification and realistic operational load remain
separate acceptance gates. No hosted graph activation, Pi restoration, production
rollout or live service access is claimed. The environment may not provide
`vd-disposable` or the workspace's referenced `vibe-kanban-vscode-web/AGENTS.md`;
use owned disposable local test directories only and report that limitation.
For local no-DB archive qualification after clean source assembly, set
`RUNNER_TEMP` to a new owned directory and run
`node --experimental-strip-types scripts/verify-recovery-release.ts recovery-dist --archives-only`
with the same exact GitHub guard identity variables, and without GH/AWS/service
credentials. CI deliberately omits this flag and retains all native Postgres tests.
