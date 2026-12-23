# Maintained recovery package release

The only release namespace is `mickmister-agent/workflow`, lightweight tag
`recovery-0.0.6-recovery.1`. This is a GitHub Release of ordinary archives, not npm
publication. Core stays 0.0.5; runtime/store are 0.0.4-recovery.1 and
0.0.6-recovery.1. All three must come from one source commit.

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

Only archives and manifest.json cross jobs as an Actions artifact. Raw database,
server/test logs and consumer lock/tree stay runner-private; parent must retain
available private evidence before runner cleanup. They must never be uploaded as
build manifests or public artifacts.

Publication checks the live remote tag commit. Annotated tags are refused. It
creates one draft, uploads each asset once, downloads and hashes every asset,
then publishes and reads back. Never use `--clobber`, move a tag, or retry an
uncertain write. A later run with an existing release reconciles read-only: only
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
