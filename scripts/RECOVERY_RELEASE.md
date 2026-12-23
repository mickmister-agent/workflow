# Maintained recovery package release

The only release namespace is `mickmister-agent/workflow`, lightweight tag
`recovery-0.0.6-recovery.3`. This is a GitHub Release of ordinary archives, not npm
publication. Core stays 0.0.5; runtime/store are 0.0.4-recovery.3 and
0.0.6-recovery.3. All three must come from one source commit.

`workflow_dispatch` runs hosted qualification without a publication credential.
A matching owned tag runs the same checks before a separate publication job.
Do not use this workflow to publish the TanStack namespace. Upstream release.yml
is unchanged. Check actual native results before accepting qualification.

The scripts run existing core/runtime/store tests (store serially), types, builds,
publint, documentation and workspace consistency checks. Test stdout/stderr is
kept under `$RUNNER_TEMP/recovery-private`, not in Actions artifacts or console
payloads. Native PostgreSQL uses Ubuntu packages and an isolated runner-user
cluster/socket; its actual server version is printed. No cloud/Fly secrets or
Docker are needed. The fresh consumer installs exactly the three local archives,
overrides all three logical names, checks nested resolution and executes their
compiled ESM in separate OS processes. Package-owned SQL 0000/0001/0002 is applied
from the installed archive. The release manifest checks exact migration/rollout
file hashes against source, plus SHA256/SRI, versions and dependency closure.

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
`@tanstack/workflow-runtime`, and `@tanstack/workflow-store-drizzle-postgres` to
the exact downloaded archives verified against the release manifest and retain
the generated lockfile/integrity. Do not install just the store and allow npm to
resolve upstream siblings. Rollout requires paired runtime/store with old workers
drained; see the packaged DELIVERY_RECOVERY.md and SCHEMA_MIGRATIONS.md. Legacy
lost payloads are unrecoverable. No custom scheduler/replay engine is introduced.
