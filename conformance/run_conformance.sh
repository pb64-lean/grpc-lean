#!/usr/bin/env bash
# Runs the protobuf conformance runner against the Lean test program.
set -euo pipefail
runner="$1"
testee="$2"
failure_list="$3"
exec "$runner" --enforce_recommended --failure_list "$failure_list" "$testee"
