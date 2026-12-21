# Protobuf runtime and code generator

The protobuf half of `rules_lean_grpc`: a wire-format runtime and
`protoc-gen-lean4`, a protoc plugin that writes ordinary Lean source. It began
as a copy of [Lean-zh/protobuf](https://github.com/Lean-zh/protobuf).

| Path | Contents |
|---|---|
| `Protobuf/Encoding` | Wire types, varints, message parsing and serialization, the direct encoder, and the helpers generated codecs call (`Generated.lean`). |
| `Protobuf/Codegen` | The source emitter: descriptor analysis (`Model`), declarations (`Emit`), per-file ordering (`File`), identifier quoting (`Names`). |
| `Protobuf/Google` | Generated types for `descriptor.proto`, `plugin.proto`, `timestamp.proto`, and `duration.proto`. |
| `Plugin.lean` | `protoc-gen-lean4`: module headers, reflection descriptors, and gRPC service bindings around the emitter's output. |

Use the generator through `lean_proto_library` in the parent module. Consumers
can depend on `@grpc_lean_protobuf//:protobuf` for the runtime. Use the same
revision for `rules_lean_grpc`, `grpc_lean_protobuf`, and
`grpc_lean_protobuf_binary` (compatibility level 3). In the consumer's root
`MODULE.bazel`, use `version = "0.3.0"` and SHA-256 `archive_override` pins with
a separate strip prefix for each module. A runtime-only consumer needs the
two protobuf module overrides and the public `rules_lean` pin.
[Consumer setup](../../../README.md#consuming-the-bazel-modules)

`nixpkgs.nix`, `nixpkgs.json`, and the toolchain declaration in `MODULE.bazel`
provide Lean 4.31 labels for unmigrated sibling repositories. Register the Lean
4.35.0 toolchain in the consuming root module for `0.3.0`.

## Migrating to 0.3.0

Regenerate service bindings with the matching plugin. All four RPC shapes
take a `Grpc.RequestContext` first and return a `Grpc.GrpcM` action. Streaming
directions use `Grpc.MessageStream`. Handle duplicate methods when calling
`register` and use `fileDescriptors` for reflection.
[Server migration](../../../README.md#migrating-to-030)

For earlier notation-based projects, move schemas into `.proto` files and
import the plain Lean modules produced by `lean_proto_library`. Use structure
literals and updates to build messages and set fields.

Remove uses of `Protobuf.Notation`, `Protobuf.Elab`, `Protobuf.Versions`,
`#load_proto_file`, `#load_proto_dir`, the `<~`, `<~?`, `<~f`, and `<~p` setter
notation, and typed extension accessors. Drop `backend = "notation"` from
`lean_proto_library` calls.

### Schema support

The binary proto3 codecs pass the upstream conformance suite
(`//conformance` in the parent module). The bootstrap proto2 subset covers
explicit presence, `required`, and unpacked repeated fields. To use that
subset, invoke the protoc plugin with `allow_proto2=true`. The Bazel rule
generates codecs from proto3 schemas.

Proto2 groups, explicit defaults, and closed enums, protobuf editions, and
protobuf JSON and text formats are unsupported. Extension bytes are preserved
in unknown fields of the extended message.

## Generated code

Each `.proto` file becomes one Lean module. Names follow the schema: package
`a.b` with message `M` gives the structure `a.b.M`, a nested enum `M.E` gives
`a.b.M.E`, and a oneof `o` gives the sum type `a.b.M.o_Type` held in the field
`o : Option a.b.M.o_Type`.

| Schema | Lean |
|---|---|
| scalar or enum field | the value itself; its zero value is not serialized |
| `optional` scalar or enum | `Option` |
| message field | `Option` |
| `repeated` | `Array` |
| `map<K, V>` | `Std.HashMap K V` (`Protobuf.RecursiveMap` when `V` is in the same recursive group) |
| enum | an inductive with one constructor per value and `«Unknown.Value» (raw : Int32)` |

Every message also carries `«Unknown.Fields»`, so fields the schema does not
declare survive a decode and re-encode.

At the wire level, `ProtoVal.LEN` holds a `ByteSlice`. Nested messages and
packed fields read bounded regions of the original input without copying.
An unknown LEN field retains that input while the slice is live. Generated
`bytes` fields still return `ByteArray`. For low-level code, `open Protobuf.Encoding`
allows `.LEN bytes` to accept a `ByteArray` through a scoped coercion. Otherwise,
use `Protobuf.Encoding.ProtoVal.LEN bytes.toByteSlice`. Use `slice.toByteArray`
to copy just the payload, or `value.isLEN?` to obtain `Option ByteArray`.

For a message `T` the generator emits `T.encode`, `T.decode`, their
`WithOptions` forms, `T.merge`, `T.«Default.Value»`, an `Inhabited` instance,
presence predicates `T.has_<field>`, and `T.<field>D` readers that return the
default for an absent optional field. Oneof members get the same readers on the
enclosing message.

Generated source has no macro hygiene. It refers to core declarations through
`_root_`, and to schema types by their full names. A field whose name is a Lean
keyword is written between `«»`; `Protobuf/Codegen/Names.lean` holds the keyword
list for the supported compiler.

## Regenerating the checked-in types

The generator reads descriptors through the types in `Protobuf/Google`, so they
cannot be produced during its own build. After changing the emitter or the
files under `proto/`, run from the parent module:

```sh
bazel run //:update_protobuf_generated_sources
bazel test //:protobuf_generated_sources_test
```

If an emitter change breaks those types' own compilation, fix the emitter with
the previous copy in place and regenerate afterwards.
