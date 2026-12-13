#!/bin/bash -p
# DSH passes its generic profile before "--". Its host-root bind must never
# participate in a public projection. Only the host-generated argv is accepted.
set -eu
here=${BASH_SOURCE[0]%/*}
mounts=()
argv_file=bwrap-layout.argv
if [[ "${1:-}" == --fs-worker ]]; then
  argv_file=bwrap-fs-layout.argv
  shift
fi
while IFS= read -r -d '' arg; do
  mounts+=("$arg")
done < "$here/$argv_file"
while [ "$#" -gt 0 ] && [ "$1" != -- ]; do shift; done
[ "$#" -gt 1 ] && [ "${#mounts[@]}" -gt 0 ] || { echo 'bwrap: missing compiled layout or command' >&2; exit 125; }
shift
if [[ "$argv_file" == bwrap-layout.argv && -n "${CORTEX_PUBLIC_WORKDIR:-}" ]]; then
  # materialize() ends the shell layout with the default --chdir pair.
  # Replace its value: two --chdirs emit a warning that DSH can mistake
  # for an unavailable sandbox when an ordinary command exits nonzero.
  mounts[-1]=$CORTEX_PUBLIC_WORKDIR
fi
exec "${mounts[@]}" -- "$@"
