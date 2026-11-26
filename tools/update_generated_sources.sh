#!/usr/bin/env bash
# Copies the generator's output over the checked-in generated sources. Run it
# with `bazel run //:update_protobuf_generated_sources`.
set -euo pipefail

destination="${BUILD_WORKSPACE_DIRECTORY:?run this through bazel run}/third_party/Lean-zh/protobuf/Protobuf/Google"
for file in "$@"; do
  install -m 0644 "$file" "$destination/$(basename "$file")"
  echo "updated $destination/$(basename "$file")"
done
