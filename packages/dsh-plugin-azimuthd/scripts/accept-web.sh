#!/usr/bin/env bash
# Run the isolated real-DSH acceptance scenarios with the supplied runtime.
set -euo pipefail
runtime=${1:?Usage: accept-web.sh RUNTIME OUTPUT [CHROMIUM]}
output=${2:?Usage: accept-web.sh RUNTIME OUTPUT [CHROMIUM]}
browser=${3:-}
script=$(cd "$(dirname "$0")" && pwd)/web-e2e.py
python=${PYTHON:-python3}
mkdir -p "$output"
args=(--runtime "$runtime" --core)
if [[ -n "$browser" ]]; then args+=(--browser "$browser"); fi
run() {
  name=$1
  shift
  printf '%s\n' "Running $name"
  "$python" "$script" "${args[@]}" --output "$output/$name" "$@"
}
run automatic-and-lifecycle --lifecycle --tools --journal
run restart-and-persistence --recovery
run manual-attach --manual
run public-env --tier public
run semi-public-env --tier semi_public
run bridge-env --bridge-environment
run public-binding --restricted public
run semi-public-binding --restricted semi_public
run bridge-binding --restricted bridge
run bridged-binding --restricted bridged
printf '%s\n' 'All real DSH acceptance scenarios passed'
