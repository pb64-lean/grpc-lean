import Lake
open Lake DSL

/-!
# lakefile.lean — IDE project model for the rules_lean_grpc runtime.

This file exists solely to feed `lake serve` the module graph for the pure Lean
gRPC runtime. Bazel owns the real build and test actions in this repository;
Lake is only used here by editors and LSP clients so that imports such as
`Grpc.Http2.Connection` and `Grpc.Server` resolve from the repo root.

Use Bazel for validation:

  bazel test //:grpc_runtime_test
-/

package «rules-lean-grpc» where
  leanOptions := #[⟨`experimental.module, true⟩]

require «lean-common-utils» from git
  "https://github.com/pb64-lean/lean-common-utils.git" @ "1127e3438dcabe2920224714008a75466d5ea123"
require «tls13-lean» from git
  "https://github.com/pb64-lean/tls13-lean.git" @
  "025ec49c68e3a6ef5f1745d3e3e52258b44a54c7"
require «http2-lean» from git
  "https://github.com/pb64-lean/http2-lean.git" @
  "5350b5c1be849925dad797f0bd4966588a3839ed"

/- Keep the editor's Lake module graph aligned with MODULE.bazel. Bazel remains
   the authoritative build system. -/
lean_lib «Binary» where
  srcDir := "third_party/Lean-zh/binary"

lean_lib «Protobuf» where
  srcDir := "third_party/Lean-zh/protobuf"

lean_lib «Zlib» where
  srcDir := "."
  roots := #[`Zlib.Gzip]

@[default_target]
lean_lib «Grpc» where
  srcDir := "."
  roots := #[`Grpc, `Grpc.Tls.Rest]
