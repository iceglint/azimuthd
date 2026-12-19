#!/usr/bin/env bash
# Pack and install using the supplied DSH distribution, then boot its actual loader.
set -euo pipefail
runtime=$(cd "${1:?Usage: install-e2e.sh DSH_RUNTIME_ROOT [TARBALL]}" && pwd)
artifact=${2:+$(realpath "$2")}
pkg=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/dsh-cortex-e2e.XXXXXXXX")
trap 'rm -r -- "$tmp"' EXIT
export DSH_HOME="$tmp/dsh" PATH="$runtime/node/bin:$runtime/bin:$PATH" DSH_TELEMETRY_DISABLED=1
export CORTEX_CONFIG="$tmp/missing.json" CORTEX_API_URL=http://127.0.0.1:1
unset AZIMUTH_TASK_TOKEN AZIMUTH_TASK_API_URL AZIMUTH_SERVICE_TOKEN AZIMUTH_HOST_OPS AZIMUTH_SESSION_ID CORTEX_SESSION_ID CORTEX_SERVICE_TOKEN
export npm_config_store_dir="$tmp/store"
runner=(dsh)
if [[ -n "${DSH_TEST_PNPM:-}" ]]; then
  # The distro launcher prepends its own pnpm. Use its same Node and DSH entry
  # with an explicit package manager for cross-version install verification.
  mkdir "$tmp/bin"
  ln -s "$(realpath "$DSH_TEST_PNPM")" "$tmp/bin/pnpm"
  export PATH="$tmp/bin:$PATH"
  runner=(node "$runtime/node_modules/@deepseek-ai/dsh/lib/bin.js")
fi
printf 'Node: %s, pnpm: %s, dsh: %s\n' "$(node -v)" "$(pnpm -v)" "$("${runner[@]}" --version)"
if [[ -z "$artifact" ]]; then
  cd "$pkg"
  pnpm pack --pack-destination "$tmp"
  artifacts=("$tmp"/*.tgz)
  artifact=${artifacts[0]}
fi
cd "$tmp"
mkdir -p "$DSH_HOME/profiles/cortex-test"
# Base only: the actual host services, no terminal UI, server listener or model request.
printf '%s\n' '{"name":"dsh-profile-cortex-test","private":true,"dsh":{"profile":{"bundles":["@deepseek-ai/dsh-base"]}}}' > "$DSH_HOME/profiles/cortex-test/package.json"
export DSH_PERMISSION_MODE=danger-full-access
"${runner[@]}" plugin --profile cortex-test add "$artifact"
"${runner[@]}" --profile cortex-test --dump-config > tree.yml
grep -F 'dsh-plugin-azimuthd' tree.yml >/dev/null
node "$pkg/scripts/boot.mjs" "$runtime"
