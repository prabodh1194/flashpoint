#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT="$DIR/.cloudflare/output/v1"
ACCOUNT_ID="9d85e05d12ed9af11c468ce7df0f53ff"
KV_NAMESPACE_ID="0557c88418a64a58a0040a80f39d2c1c"

rm -rf "$DIR/.cloudflare"
mkdir -p "$OUT/workers/default/bundle"
cp "$DIR/worker.js" "$OUT/workers/default/bundle/index.js"

cat >"$OUT/config.json" <<JSON
{"producer":{"name":"@cloudflare/vite-plugin","version":"2.0.0-rc.7"},"settings":{"accountId":"${ACCOUNT_ID}"},"buildContext":{"isPreview":false,"mode":"production"}}
JSON

cat >"$OUT/workers/default/worker.config.json" <<JSON
{"name":"flashpoint-waitlist","compatibilityDate":"2026-11-29","triggers":[{"type":"fetch","pattern":"waitlist.flashpointdb.com/*","zone":"flashpointdb.com"}],"observability":{"enabled":true,"logs":{"enabled":true,"invocationLogs":true},"traces":{"enabled":true}},"workersDev":false,"env":{"WAITLIST":{"type":"kv","id":"${KV_NAMESPACE_ID}"}},"manifest":{"type":"partial","mainModule":"index.js","modules":{}}}
JSON

(cd "$DIR" && CI=true cf deploy --prebuilt --mode production --force)
