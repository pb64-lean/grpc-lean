#!/usr/bin/env bash
# Compares checked-in generated sources with the generator's current output.
# Arguments are files; each base name must be given twice, the checked-in copy
# first.
set -euo pipefail

declare -A first
status=0
for file in "$@"; do
  name="$(basename "$file")"
  if [[ -z "${first[$name]:-}" ]]; then
    first[$name]="$file"
  elif ! diff -u "${first[$name]}" "$file" >&2; then
    echo "$name: the checked-in copy is stale; run" >&2
    echo "  bazel run //:update_protobuf_generated_sources" >&2
    status=1
  fi
done
exit "$status"
