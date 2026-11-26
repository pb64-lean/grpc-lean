# Protobuf runtime and code generator

The protobuf half of `rules_lean_grpc`: a wire-format runtime and
`protoc-gen-lean4`, a protoc plugin that writes ordinary Lean source. It began
as a copy of [Lean-zh/protobuf](https://github.com/Lean-zh/protobuf) and has
since diverged; that project's schema notation and `#load_proto_file` commands
are not part of it.

| Path | Contents |
|---|---|
| `Protobuf/Encoding` | Wire types, varints, message parsing and serialization, the direct encoder, and the helpers generated codecs call (`Generated.lean`). |
| `Protobuf/Codegen` | The source emitter: descriptor analysis (`Model`), declarations (`Emit`), per-file ordering (`File`), identifier quoting (`Names`). |
| `Protobuf/Google` | Generated types for `descriptor.proto`, `plugin.proto`, `timestamp.proto`, and `duration.proto`. |
| `Plugin.lean` | `protoc-gen-lean4`: module headers, reflection descriptors, and gRPC service bindings around the emitter's output. |

Use the generator through `lean_proto_library` in the parent module. It is
built and tested from there; this directory is a Bazel module only so that
consumers can depend on the runtime without the gRPC library.

`nixpkgs.nix`, `nixpkgs.json`, and the toolchain declaration in `MODULE.bazel`
define Lean 4.31. Sibling repositories that have not moved to 4.35 load them
from this module by label, and their lockfiles record that declaration, so they
are kept unchanged. The parent module builds with the 4.35 definition under its
own `nix/` directory.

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

For a message `T` the generator emits `T.encode`, `T.decode`, their
`WithOptions` forms, `T.merge`, `T.«Default.Value»`, an `Inhabited` instance,
presence predicates `T.has_<field>`, and `T.<field>D` readers that return the
default for an absent optional field. Oneof members get the same readers on the
enclosing message.

Generated source has no macro hygiene. It refers to core declarations through
`_root_`, and to schema types by their full names. A field whose name is a Lean
keyword is written between `«»`; `Protobuf/Codegen/Names.lean` holds the keyword
list for the supported compiler.

## Schema support

proto3 binary encoding and decoding pass the upstream conformance suite, which
`//conformance` in the parent module runs. JSON and text format are not
implemented.

proto2 input is accepted only with the plugin option `allow_proto2=true`, which
`lean_proto_library` does not set, and only as far as `descriptor.proto` needs:
explicit presence, `required`, and unpacked repeated fields. Groups are
rejected. Enums are decoded as open, `default` options are not applied, and
editions are not supported.

Extensions are not modelled. Their values remain in the unknown fields of the
extended message.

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
