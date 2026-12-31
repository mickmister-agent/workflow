#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
echo 'Build package and test strict compiled consumer in an owned directory outside the workspace'
pnpm run build
tmp=$(mktemp -d /tmp/workflow-s3-consumer.XXXXXX)
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/package"
cp package.json "$tmp/package/"
cp -R dist "$tmp/package/"
cp test/installed-consumer.ts "$tmp/consumer.ts"
printf '%s\n' '{"name":"compiled-s3-consumer","private":true,"type":"module","packageManager":"pnpm@10.33.2","dependencies":{"@candidate/workflow-store-s3":"file:./package","@tanstack/workflow-core":"0.0.5","@tanstack/workflow-runtime":"0.0.4"},"devDependencies":{"typescript":"5.9.3","@types/node":"22.15.30"}}' > "$tmp/package.json"
# Empty workspace prevents discovery of any ancestor workspace policy.
printf 'packages: []\n' > "$tmp/pnpm-workspace.yaml"
cd "$tmp"
pnpm install --ignore-workspace --ignore-scripts --registry=https://registry.npmjs.org
pnpm exec tsc --strict --target es2022 --module nodenext --outDir out consumer.ts
node out/consumer.js
