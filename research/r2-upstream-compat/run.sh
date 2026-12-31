#!/usr/bin/env bash
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
repo=$(git -C "$here" rev-parse --show-toplevel)
# vd-disposable is not installed on the qualification machine. Own and clean only
# the directory created here; never use a sibling worktree's node_modules.
consumer=$(mktemp -d "${TMPDIR:-/tmp}/tanstack-r2-compat.XXXXXX")
trap 'rm -rf -- "$consumer"' EXIT
cp "$here"/{package.json,pnpm-lock.yaml,boundary.ts,experiment.test.ts,admit-child.ts,protected-action.ts,action-contract.ts,action-child.ts,action-recovery.test.ts,native-store.ts,paused-action.ts,paused-child.ts,paused-recovery.test.ts} "$consumer/"
printf 'packages: []\n' > "$consumer/pnpm-workspace.yaml"
printf 'registry=https://registry.npmjs.org\nstore-dir=/var/tmp/vibe-kanban/worktrees/.pnpm-store\ncache-dir=/home/vkuser/.cache/pnpm\n' > "$consumer/.npmrc"
git -C "$repo" show 8f1afda5fc63f4b59fe566eee68171a794fe75e5:packages/workflow-store-s3/src/index.ts > "$consumer/adapter.ts"
git -C "$repo" show 8f1afda5fc63f4b59fe566eee68171a794fe75e5:packages/workflow-store-s3/tests/transport.ts > "$consumer/transport.ts"
echo 'Goal: install exact registry packages, no scripts, no workspace resolution; run local-only compatibility reproductions.'
cd "$consumer"
pnpm --version
pnpm install --frozen-lockfile --ignore-scripts --registry=https://registry.npmjs.org
pnpm list --depth 1
# Published source must match the named upstream reference, not just a version label.
for package in workflow-core workflow-runtime; do
  while IFS= read -r path; do
    git -C "$repo" show "30511ade64f4239127f5443680a0cb3420e8ee66:$path" | cmp - "node_modules/@tanstack/$package/${path#packages/$package/}"
  done < <(git -C "$repo" ls-tree -r --name-only 30511ade64f4239127f5443680a0cb3420e8ee66 "packages/$package/src")
done
echo 'Published source matches upstream 30511ad (all 20 source files).'
# The unchanged fork adapter does NOT typecheck against these official types.
# Runtime tests use TS transpilation only, explicitly not a successful build.
if pnpm exec tsc --noEmit --skipLibCheck --target es2022 --module nodenext adapter.ts > type-errors.txt 2>&1; then
  echo 'Unexpected adapter typecheck success' >&2; exit 1
fi
grep -F "has no exported member 'PendingRunDelivery'" type-errors.txt
grep -F "has no exported member 'RunWriteFence'" type-errors.txt
# The new application protocol compiles strictly against official exports. The
# historical adapter/bridge remain deliberately excluded, not cast into validity.
pnpm exec tsc --noEmit --strict --skipLibCheck --target es2022 --module nodenext --allowImportingTsExtensions protected-action.ts action-contract.ts
# Entire NEW executable import graph, not merely a compile-only fixture. The
# fork adapter/boundary are not reachable from paused-child.ts.
pnpm exec tsc --noEmit --strict --target es2022 --module nodenext --allowImportingTsExtensions native-store.ts paused-action.ts paused-child.ts
node --import tsx --test --test-concurrency=1 experiment.test.ts action-recovery.test.ts paused-recovery.test.ts
