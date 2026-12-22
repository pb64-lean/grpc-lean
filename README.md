# grpc-lean

[![CI](https://github.com/pb64-lean/grpc-lean/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/pb64-lean/grpc-lean/actions/workflows/ci.yml) [![Assurance](https://github.com/pb64-lean/grpc-lean/actions/workflows/assurance.yml/badge.svg?branch=main)](https://github.com/pb64-lean/grpc-lean/actions/workflows/assurance.yml)

Protocol Buffers and gRPC for Lean 4: a pure-Lean gRPC client/server runtime,
protobuf codegen wired into Bazel, TLS 1.3 termination, and health + reflection
services. It uses [`http2-lean`](https://github.com/pb64-lean/http2-lean) for
generic HTTP/2, HPACK, network-runtime, trust-anchor, and TLS-session
foundations, and [`tls13-lean`](https://github.com/pb64-lean/tls13-lean) for
TLS 1.3 and cryptography. [`lean-common-utils`](https://github.com/pb64-lean/lean-common-utils)
supplies endian, Base64, hex and percent-encoding helpers. The Bazel module is
named **`rules_lean_grpc`**.

The gRPC message framing, metadata, status, RPC lifecycle, deadlines, and
cancellation layers are implemented in Lean in this repository. Its only
first-party C is the bounded zlib shim used for gzip message compression;
generic native runtime boundaries belong to the HTTP/2 dependency.

```mermaid
flowchart TB
    subgraph codegen [Build time]
        P[".proto files"] --> PL["protoc + protoc-gen-lean4<br/>(lean_proto_library)"]
        PL --> GEN["Generated Lean:<br/>messages + typed service structures"]
    end
    subgraph runtime [Runtime]
        GEN --> REG["Grpc.Registry<br/>unary / server / client / bidi handlers"]
        REG --> GH2["Grpc.Http2: RPC stream lifecycle,<br/>dispatch, deadlines, keepalive"]
        GH2 --> H2["http2-lean: frames, HPACK,<br/>headers and shared runtime"]
        GH2 --> TCP["Std.Async TCP (plaintext h2c)"]
        GH2 --> TLS["http2-lean TLS sessions → tls13-lean → HACL*, BearSSL, Fiat Crypto, mlkem-native"]
        CL["Grpc.Client<br/>reader/writer tasks, per-call handles"] --> GH2
        SVC["Grpc.Services.Health<br/>Grpc.Services.Reflection"] --> REG
    end
```

## Feature surface

| Area | Status |
| --- | --- |
| RPC shapes | Unary, server streaming, client streaming, and bidirectional streaming. Both raw and typed handlers receive the call context. Every streaming direction uses `MessageStream`. |
| Deadlines | `grpc-timeout` becomes an absolute `MonoInstantNs` at END_HEADERS. Each connection uses one scheduler for authorization, request bodies, handlers and output waits. Expiry sends `DEADLINE_EXCEEDED` at a message boundary or resets a partially transmitted message. Calls without a timeout run unbounded. |
| Early authorization | Registered methods and pure policies resolve inline at END_HEADERS. Effectful policies run in the call task while the reader stages a bounded amount of raw DATA. Only authorized calls can decode messages and enter a handler. |
| Message limits | Per-registry and per-client send/receive caps (`RESOURCE_EXHAUSTED`); 4 MiB default. Client stream flow control also caps cumulative normalized response bytes retained before application consumption, so gzip expansion cannot bypass the receive-window memory bound |
| Compression | gzip both directions (see below) |
| Metadata | ASCII + `-bin` base64 binary metadata, full validation (pseudo-header rules, forbidden connection headers, reserved response/trailer names) |
| Health | `grpc.health.v1.Health` `Check` + `Watch`, per-service status, terminal shutdown |
| Reflection | `grpc.reflection.v1` and `v1alpha` `ServerReflectionInfo`; `registerV1With` registers stable v1 only. `ListServices` is derived from the registry automatically. Generated services expose transitive `fileDescriptors`; combine multiple roots with checked `mergeDescriptorSets`, then pass the result to `registerWith` or `registerV1With`. The opt-in `//:grpc_standard_service_descriptors` target and `Grpc.Services.StandardDescriptors` module provide the Health and stable-v1 Reflection schemas. Filename, symbol, extension, and extension-number queries return closed descriptor sets; unknown files answer `NOT_FOUND` |
| Keepalive | Opt-in server PING keepalive with ack timeout over plaintext and TLS managed paths |
| Graceful shutdown | `shutdown` sends GOAWAY(NO_ERROR), discards streams beyond the GOAWAY boundary, and `wait` drains with a timeout — over both h2c and TLS |
| Connection lifecycle | Every managed plaintext/TLS teardown records one `CloseCause`, with the last 64 readable from `Grpc.Server.closedConnections`. Once HTTP/2 is established and the peer is still readable, teardown makes a best-effort GOAWAY carrying that cause (sealed through TLS); a peer that already closed, or a connection still in TLS handshake, cannot receive one. After shutdown, exact connection owners are observed with a finite bound but never cancelled out from under nested work: timeout leaves the owner and connection registered and returns an ownership error. `acceptFailure?`/`checkAccepting` expose the accept loop while it runs |
| Cancellation | Each call has a read-only `CancellationSignal`. Deadlines, peer resets, disconnects and forced shutdown wake cooperative waits. The connection retains the exact operation and its stream cleanup until they finish. |
| Error scope | Framing failures are split per RFC 9113 §5.4. Newly invalid DATA on a previously closed stream, HEADERS over `MAX_CONCURRENT_STREAMS`, an open stream exceeding its own receive window, or a PRIORITY frame whose length is not 5 octets (§6.3, FRAME_SIZE_ERROR) answer RST_STREAM while the connection keeps serving. Once a stream has been locally reset, late in-flight DATA is absorbed with connection-only flow credit and no repeat reset, and late field blocks are HPACK-decoded before being discarded. Connection errors — preface violation, CONTINUATION sequencing, stream-id monotonicity, connection-window overflow, or an undecodable field block — still end the connection with GOAWAY. Well-formed deprecated PRIORITY dependency semantics are ignored, including on idle streams; PRIORITY on stream 0 stays connection-fatal. Every connection-scoped check names the RFC rule it follows, and a header refusal is deferred until HPACK has consumed the complete field block |

## Server

```lean
import Grpc

def registry : Except Grpc.DuplicateMethod Grpc.Registry :=
  Grpc.Registry.empty.registerUnary ⟨"demo.Echo", "Call"⟩ fun request => do
    request.toRequestContext.checkActive
    return { data := request.data, status := Grpc.Status.ok }

def main : IO Unit := do
  let server ← Grpc.Server.serve (← IO.ofExcept registry) { address := Grpc.Server.anyIPv4 50051 }
  Grpc.Server.wait server
```

### Async handlers and streams

`GrpcM α` is `ExceptT Grpc.Status Std.Async.Async α`. Use `throw` for a gRPC
status, `GrpcM.ofAsync` for native async operations and `GrpcM.ofIO` for short
IO actions. `GrpcM.ofIO` executes on the current worker, so blocking inside
it still occupies that worker. Use `action.runCatching` for an async result
of type `Except Status α` and `action.runBlocking` at an outer IO boundary.

The first argument of every typed handler is a `RequestContext`. Raw requests
extend it and expose `request.toRequestContext`. Along with the method and
metadata, this carries the original timeout, the absolute deadline in
monotonic nanoseconds, and a read-only cancellation signal. The managed
transport and standalone dispatch helpers drive cancellation. Use
`ctx.remainingDeadline` to read the remaining budget, `ctx.checkActive` before
work, `ctx.sleep ms` for an interruptible delay, or `ctx.waitCancelled` to
observe the reason.

`GrpcM.awaitPromise p` suspends until the promise completes. To withdraw the
wait on cancellation, use `ctx.awaitPromise p onCancel`. The optional cleanup
runs at most once. `ctx.awaitTask` observes a shared task without cancelling
it and `ctx.awaitSelector` accepts a native selector. All three return a typed
status if the call stops. An abandoned promise reports an internal error.

Read a stream with `recv?`, transform it with `mapM`, or use `collectUpTo n`
to reject an extra message with `RESOURCE_EXHAUSTED`. Cancel abandoned streams.
`ctx.pipe` creates a cancellation-aware producer with capacity 16 by default.
A full pipe suspends sends. `close` and `fail` let queued messages drain first.
`MessageStream.produce` owns a producer task and joins it on EOF, failure or
cancellation. Pass `(cancellation := some ctx.cancellation)` and use context
waits for any other work in the producer.

### Method-local authentication

An authenticated method resolves a principal from the completed request
headers. The selected handler receives an `Authenticated Principal` capability.

```lean
def authenticator : Grpc.RequestAuthenticator Principal := .pure fun ctx =>
  match ctx.metadata.getLast? "authorization" with
  | some bearer => resolveBearer bearer       -- Except Grpc.Status Principal
  | none => .error (Grpc.Status.error .unauthenticated "missing bearer token")

def registry : Except Grpc.DuplicateMethod Grpc.Registry :=
  Grpc.Registry.empty.registerAuthenticatedUnaryCodec
    createWidgetMethod authenticator CreateWidgetRequest.decode Widget.encode
    fun ctx principal request => do
      ctx.checkActive
      createWidget principal.value request
```

`RequestAuthenticator.pure` is for bounded, non-blocking checks.
`RequestAuthenticator.effectful` accepts a `GrpcM` lookup. All four shapes
support authenticated codecs. `Registry.registerAuthenticated` accepts a raw
handler indexed by shape. Method-local authentication runs first, followed by
the last installed global policy (`withPureRequestHeaderAuthorizer` or
`withRequestHeaderAuthorizer`). Each `withHandlerInterceptor` wrapper sees the
selected handler. In-memory `Registry.dispatch*` calls use the same policies.

Each method registration returns `Except DuplicateMethod Registry`. Generated
services chain these checks and return the new registry only if all methods
are available. A duplicate within the service or in the existing registry
rejects the whole operation. See the [generated-service example](examples/lean_proto/NoteServer.lean)
for all four shapes and reflection registration.

### Serving and shutdown

Use `serve` or `serveTls` for a managed accept loop with connection tracking,
keepalive and shutdown. Use `serveForever` or `acceptOne` for an unmanaged
loop and `serveClient` for an existing socket. `Grpc.Server.Config`
covers address, backlog, read size, `TCP_NODELAY`, `maxConcurrentStreams`,
`maxHeaderListSize`, and keepalive interval/timeout. The local `maxCallOwners`
limit counts starting, active and retiring calls on each connection, including
cleanup still running after a reset. It defaults to twice the stream limit
(at least one), or 200 when the stream limit is unset. Set a positive override
to change it. At capacity the server sends `REFUSED_STREAM` before authorization.

Unmanaged and bring-your-own-socket entry points return `Std.Async.Async`. Spawn them with
`Async.toIO` when crossing into an `IO` lifecycle. Likewise, all in-flight
client call and stream operations run in `Async`, including bounded
cooperative `Client.close`; connection setup and explicit `Async.block`
boundaries stay in `IO`.

A managed connection never dies without a local record. Every teardown path records a
`CloseCause` — peer close, server shutdown, keepalive timeout, connection error,
or a failure of the connection task itself. If HTTP/2 has started and the peer
has not already gone, teardown makes a best-effort GOAWAY whose debug data is
that cause before transport retirement. Peer-initiated EOF and failures during
the TLS handshake cannot be announced with an HTTP/2 frame. Locally the last 64 causes are readable from
`Grpc.Server.closedConnections`. `Grpc.Server.acceptFailure?` /
`checkAccepting` expose the accept loop while the server runs, so a dead accept
loop is a reportable failure instead of clients hanging on connect.

Use `Grpc.Server.shutdownAsync` to stop accepting connections and send GOAWAY,
and `Grpc.Server.waitAsync` to join from an `Async` task. The `shutdown` and
`wait` functions are synchronous entry points for `IO`. Waiting before
shutdown keeps serving until shutdown or an accept failure. A finite grace
period (30 seconds by default) covers the last accept and connection drain
together. Passing `none` allows unbounded graceful drain. After the grace
period the server signals remaining calls and allows three seconds for owner
cleanup. A handler or `MessageStream.cancel` callback that ignores cancellation
can cause an ownership-timeout error. Its connection task remains registered
for a later wait. A fatal TLS writer failure initiates bounded transport
shutdown immediately so a stuck callback cannot delay EOF for other calls.

Every teardown then attempts to retire the local socket in `Async`, including after peer
EOF (which is only a read-side half-close). Writer drain and write-side shutdown
each have a short timeout so a stalled peer cannot block teardown. The server
disarms the timeout when the operation finishes early. A TLS server handshake
send also has bounded cleanup. Its TLS continuation ends on shutdown, but the
uncancellable native send promise can remain. Lean 4.35's
`Std.Internal.UV.TCP.Socket` offers `shutdown` but no `close`, so prompt FIN is
best-effort. A timed-out `uv_shutdown` can retain descriptor ownership until it
settles. Deterministic descriptor release at the teardown point is outside the
available transport contract because it requires `uv_close`.

A complete server (all four RPC shapes plus reflection) is
`examples/lean_proto/NoteServer.lean`:

```sh
bazel run //examples/lean_proto:note_server -- 50051
```

## Client

Use `Grpc.Client.connectAsync` or `connectTlsAsync` in an async caller.
The synchronous `connect` and `connectTls` wrappers are available at an IO
boundary. Each connection multiplexes calls over HTTP/2. Calls waiting for a
reply subscribe to their own stream. Capacity and request flow-control
waiters share a connection-wide signal.

- `Client.call` sends one request and expects one response.
- `Client.serverStreaming` and `Client.callRaw` return
  `Async (Except Status CallResult)`. Transport and local scope failures
  return `.error status`. Peer statuses arrive in `CallResult.status`.
- `Client.start` opens an incremental `Call` with `send`, `closeSend`, `recv?`,
  `cancel` and `finish`. Call `finish` to consume the terminal record.
  `Client.withCall` cancels and retires unfinished work when its body exits.

To forward a request from a handler, pass `ctx.downstream` as the call scope
or use `options.propagating ctx`. This inherits the read-only cancellation
signal and narrows the deadline. Only explicitly supplied outbound metadata
is sent. Incoming headers and credentials stay with the inbound call.

```lean
def forward (ctx : Grpc.RequestContext) (conn : Grpc.Client.Connection)
    (payload : ByteArray) : Grpc.GrpcM ByteArray := do
  let options : Grpc.Client.CallOptions := { timeout := some "5S" }
  let (_, reply) ← Grpc.GrpcM.ofAsyncExcept <|
    Grpc.Client.call conn "/demo.Echo/Call" payload (options.propagating ctx)
  return reply
```

`CallOptions.timeout` is a relative budget starting at invocation.
`options.withTimeout` accepts a parsed `Timeout`. If the scope also carries
an absolute `MonoInstantNs`, the earlier limit wins. The client sends only
the time remaining at stream admission in `grpc-timeout`. Local expiry
returns `DEADLINE_EXCEEDED` and other local cancellation returns `CANCELLED`.
For typed unary calls, `UnaryCall.unaryScoped` accepts the same scope.

The client advertises `grpc-accept-encoding: identity,gzip` and transparently
inflates gzip responses. It sends uncompressed requests.
See `Test/ClientTest.lean`, `Test/StreamingTest.lean` and
`Test/DownstreamPropagationTest.lean` for examples.
`Client.callRaw` and `Client.serverStreaming` preserve a failed request
send even if the peer sent early OK trailers. Early non-OK trailers still
report the peer's status. The client retains the first writer failure across
the outbound queue and the TLS record writer.
`Client.close` cooperatively joins the exact reader/writer owners with bounds.
A plaintext writer failure has its own sticky signal, so it wakes a reader even
when the peer keeps its write side open; that reader marks calls failed and
retires the transport. As on the server, the available TCP primitive is bounded
write-side `shutdown`, not hard `uv_close`: a losing shutdown promise may remain
suspended without a worker until the OS settles it.

## Managed channel

`Grpc.ManagedChannel` is a lazily connecting shared channel above
`Grpc.Client`. `ManagedChannel.create config` performs no network effects;
the first RPC starts one shared async initialization task. `Dependencies.resolve`,
`Dependencies.loadTrust` and all connector hooks return `Std.Async.Async`.
For `https://` endpoints the channel loads and pins the system trust anchors
(`Http2.TrustAnchors`) once, isolating the filesystem reads in one dedicated
task. Plaintext (`http://`) endpoints load no trust material and must be
syntactically loopback. The initializer then resolves the endpoint
(`Grpc.NameResolver` over the `Http2.NameResolver` and `Http2.Dns` boundary) —
plaintext endpoints must also resolve only to loopback addresses — and walks
the resolved addresses in order through connection attempts: TLS attempts
require an exact `h2` ALPN result, while plaintext attempts speak
prior-knowledge h2c with no ALPN step.

Use `ManagedChannel.unaryAsync` in a handler. The optional
`ManagedChannel.InvocationOptions` defaults to the channel's relative RPC
deadline and an empty scope. Passing `ctx.downstream` propagates the absolute
monotonic deadline and read-only cancellation signal. Only the channel's
configured credentials supply outbound metadata.

```lean
def forward (channel : Grpc.ManagedChannel Grpc.Client.Connection)
    (ctx : Grpc.RequestContext) (payload : ByteArray) : Grpc.GrpcM ByteArray :=
  Grpc.GrpcM.ofAsyncExcept do
    let codec := fun data => (Except.ok data : Except Unit ByteArray)
    let result ← channel.unaryAsync ctx.method codec codec payload
      { scope := ctx.downstream }
    return result.mapError Grpc.CallError.toStatus
```

The earlier of the inherited deadline and the local deadline covers setup,
credentials, capacity and the RPC itself. The monitor suspends in `Async`
and releases its parent registration before returning. `CallError.toStatus`
preserves peer status, maps local stops to `CANCELLED` or
`DEADLINE_EXCEEDED` and uses fixed messages for infrastructure failures.

Use `withGenerationAsync` to pin one connection across multiple
`generation.invokeAsync` calls. The first call pays for setup. To apply an
inherited scope during setup, pass the same options to
`withGenerationWithFirstPolicyAsync` and the first `invokeAsync`. The channel
checks the relative deadline, inherited instant and signal identity. Later
calls have independent budgets. Returning from the callback revokes admission
and waits for outstanding calls. Synchronous IO entry points join these same
operations at the caller boundary.

Callers share a connection generation. Each RPC holds an outer channel
lease and an inner connection lease. Both use the certified
`Grpc.ChannelLease` transitions, so close waits for the exact active call set.

`Grpc.ChannelOwner.Owner.withResourceAsync` holds a lease across suspension.
`Hooks.close` and `Connector.close` now return `Std.Async.Async Unit`. A leased
action can call `requestCloseAsync` to stop admission immediately. Release
all leases before calling `awaitCloseAsync` or `closeAsync`. The close hook
must also avoid joining its own task. All waiters observe the same outcome.
If an action reports uncertain cleanup, `withResourceCheckedAsync` stops
admission, releases its lease and joins close. For nested leases, use
`withResourceCheckedDeferredAsync` and join after the outer lease returns.

Clean transport failures and clean local setup failures admit a fresh
generation on a later call, while endpoint policy, trust-anchor policy,
supervisor invariants, and cleanup uncertainty are terminal and drain the
channel. After an RPC settles with a transport-ambiguous status code
(`rpcCodeRequiresGenerationRetirement`), its generation is retired and the
next call reconnects — the settled RPC is never replayed. A nested RPC can
return while an enclosing `withGenerationAsync` scope still pins the old connection.
The last user of that generation joins its transport cleanup.

Use `requestCloseAsync` to stop admission and `closeAsync` to join cleanup.
`closeWithinAsync milliseconds` observes the same close operation for a
relative budget. `awaitCloseUntilAsync` accepts an absolute `CloseDeadlineMs`
from `CloseDeadlineMs.after milliseconds`. Timing out leaves cleanup owned by
the channel. The corresponding IO wrappers use the same clock and ownership
rules.

Per-call `CallCredentials` supply refined `CredentialEntry` metadata whose
values are visible-ASCII-checked and redacted by every ordinary rendering.
Use `CallCredentials.ofEntries` for fixed metadata. A rotating provider
created with `CallCredentials.ofAsyncProvider` receives the call scope in
`fresh scope`. Use `scope.awaitSelector` for cooperative waits during refresh.
The options builder in `Grpc.UnaryCall` is deliberately module-private — no
publicly renderable `CallOptions` value carrying secret material is offered —
and its timeout, metadata, and header-installation theorems are certified
in-module against that private builder. Each unary invocation owns a local
monotonic deadline that includes waiting for peer stream capacity. A cancelled
or expired waiter leaves the queue without opening a stream. On admission,
the client sends the remaining budget in `grpc-timeout` and continues to
enforce the deadline locally. If it expires, the client cancels and joins
the call before returning. The certified kernels behind this layer — the channel-lease state
machine, the supervisor snapshot invariant, clean-close inventory, and the
`Grpc.ChannelInitialization` ownership model — are enumerated as principal
theorems in `//:grpc_assurance`.

Deliberately not claimed: connection establishment is not locally cancellable
— the resolver and connector do not expose cancellable DNS/TCP/TLS
initialization, so a cancelled or expired caller stops waiting while the
staged initializer remains owned for a later call or the close owner
(`Grpc.ManagedChannel`'s header documents this precisely).
`Grpc.ChannelInitialization` is the pure ownership kernel a future cancellable
connector must satisfy before that gap closes. On Darwin, trust-anchor reads
use Lean's finalizer-backed file handles rather than the Linux
descriptor-custody path with its consuming close.

## Codegen

```starlark
load("@rules_proto//proto:defs.bzl", "proto_library")
load("@rules_lean_grpc//:defs.bzl", "lean_proto_library")

proto_library(name = "note_proto", srcs = ["note.proto"])
lean_proto_library(
    name = "note_lean_proto",
    proto = ":note_proto",
    module_prefix = "LeanProtoExample",   # Lean namespace for generated code
)
```

`lean_proto_library` runs `protoc` with `protoc-gen-lean4`
(`third_party/Lean-zh/protobuf`, which also provides the Lean protobuf runtime)
and compiles the result with `rules_lean`. The plugin writes ordinary Lean
source: a structure per message, an inductive per enum and oneof, and their
codecs. For each proto3 `service` it adds a structure of typed handlers plus a
`register : Grpc.Registry → Service → Except Grpc.DuplicateMethod Grpc.Registry`
and transitive `fileDescriptors`. Cross-file imports are wired with
`proto_deps`. Regenerate service bindings together with the server API.

`google/protobuf/descriptor.proto`, `timestamp.proto`, and `duration.proto` are
provided by the runtime; other well-known types need their own
`lean_proto_library`. See the generated-code naming and field mappings.
[Protobuf README](third_party/Lean-zh/protobuf/README.md#generated-code)

## Migrating to 0.3.0

Upgrade all three [Bazel modules](#consuming-the-bazel-modules) together
(`compatibility_level = 3`) and regenerate service bindings with the matching
plugin. This release uses Lean 4.35.0 and breaks the synchronous handler API.

| Area | Migration |
| --- | --- |
| Handlers | Return `GrpcM α` (`ExceptT Status Std.Async.Async α`). Typed handlers take `RequestContext` first. Use `GrpcM.awaitPromise` to suspend or `ctx.awaitPromise` for a cancellable wait. |
| Streaming | Use one of the four RPC shapes and an incremental `MessageStream` in each streaming direction. Use `collectUpTo` for bounded aggregation. |
| Registration | Handle `Except DuplicateMethod Registry` from registry helpers and generated `register`. Generated services still expose `fileDescriptors` for reflection. |
| Call lifetime | The context carries an optional absolute `MonoInstantNs` deadline and a required read-only `CancellationSignal`. In tests, create a `Cancellation` owner and pass its `.signal`. |
| Downstream RPCs | Pass the `CallScope` from `ctx.downstream` to `Client` or `ManagedChannel.unaryAsync`. This forwards the deadline and cancellation only. Supply outbound metadata and credentials explicitly. Use `CallError.toStatus` at the server boundary. |

The generator supports binary proto3 and the bootstrap proto2 subset
(explicit presence, `required`, and unpacked repeated fields) through the
protoc plugin option `allow_proto2=true`. Proto2 groups, explicit defaults, and
closed enums, protobuf editions, and protobuf JSON and text formats are
unsupported. Extension bytes are preserved in unknown fields.

## HTTP/2 integration scope

The RFC-bound frame, settings, header, HPACK, and generic connection
primitives are direct `http2-lean` APIs. This repository adds the following
gRPC-facing integration and tests:

- Connection preface, SETTINGS exchange and ACK, PING/ACK, WINDOW_UPDATE,
  RST_STREAM, CONTINUATION sequencing (header blocks capped at 1 MiB), DATA
  padding and HEADERS priority-prefix stripping, stream-id validity and
  monotonicity, and `MAX_CONCURRENT_STREAMS` enforcement on inbound and outbound streams.
- The shared HTTP/2 layer checks header lists against the peer's advertised
  `MAX_HEADER_LIST_SIZE` before sending them.
- [Bounded transport writers](#bounded-transport-writers) limit queued and
  in-flight bytes and items on both plaintext and TLS connections.
- Flow control in both directions at both connection and stream level.
  Streaming request bodies use credit-on-consume: stream window credit is
  granted as the handler consumes messages, giving real backpressure; the
  advertised 4 MiB initial stream window guarantees one maximum-size message
  always fits. Outbound buffering above 4 MiB fails the RPC with
  `RESOURCE_EXHAUSTED`.
- Server handlers run concurrently. Each connection queues response and control
  frames in the order their HTTP/2 state changes commit. This keeps resets
  behind committed DATA and sends mandatory HPACK size updates before later
  header blocks. The server keeps its encoder table at zero and always marks
  `authorization` and `proxy-authorization` as never-indexed.
- Each managed call runs in one published task. A reset fences the stream
  before the reader processes later frames. A tracked cleanup task cancels
  the streams and joins the exact application task, so even a suspended
  cancellation callback leaves the reader free to serve other calls.

Unsupported or intentionally ignored:

- `PUSH_PROMISE` is rejected (`UNIMPLEMENTED`); the client fails the
  connection if a server pushes.
- `PRIORITY` frames are parsed, validated, and ignored — no priority tree.
- Inbound GOAWAY is ignored by the server (the client honors it and fails
  affected calls with `UNAVAILABLE`).
- Connection-scoped malformed framing answers GOAWAY; stream-scoped failures
  answer RST_STREAM and leave unrelated streams serving (see the table above).
- No HTTP/1.1 → h2c upgrade; plaintext is prior-knowledge h2c only.
- Transport retirement cooperatively drains each connection's sole writer,
  bounds that drain and the TCP write-side shutdown, and sends a local FIN even
  after peer EOF when the OS accepts it (peer EOF is only a half-close). There
  is no hard `uv_close`, so a timed-out native send/shutdown and its descriptor
  can outlive the Lean-level owner without occupying a worker.

## Compression

- Requests/responses with `grpc-encoding: gzip` are decompressed before
  dispatch (per message on streaming paths), guarded by a 4 MiB
  decompression-size limit in the zlib C shim. Any other `grpc-encoding`
  value is rejected with `UNIMPLEMENTED`.
- `Content-Length` counts the transmitted gRPC frames before decompression.
  The gzip decoder checks every member against a shared inflation budget and
  rejects trailing garbage. `Zlib.Gzip.compress` returns `none` on failure.
- When a client advertises gzip, the server compresses messages of at least
  1 KiB if compression succeeds and saves bytes. Otherwise it sends the
  original message. The client itself sends requests uncompressed.
- The dispatch layer (`Registry.dispatch*`) rejects messages that still carry
  the compressed flag with `UNIMPLEMENTED "compressed requests are not
  supported"` — reachable only when driving the registry directly, since the
  HTTP/2 server path decompresses first. A compressed flag without a declared
  encoding is `INTERNAL` per the gRPC spec.

## TLS

`Grpc.Server.serveTls` requires `h2` in the TLS 1.3 ClientHello. A missing
or incompatible ALPN offer fails before the server requests a client certificate.
`Client.Config.scheme` defaults to `none`. Plaintext requests use `http` and
TLS requests use `https` unless a scheme is explicitly supplied.
`Grpc.Tls.Rest.serve` serves one HTTP/1.x JSON request per TLS connection.
The request line must specify HTTP/1.0 or HTTP/1.1. The request head,
including the terminating blank line, is limited to 16 KiB (HTTP 431).
It accepts fixed-length bodies up to 4 MiB and returns HTTP 413 for a larger
`Content-Length` before waiting for body bytes. It rejects ambiguous framing
and unsupported transfer codings and waits for the entire declared body
before dispatch. Both `Grpc.Tls.Rest.waitAsync` and its `IO` wrapper
`Grpc.Tls.Rest.wait` initiate REST shutdown. Concurrent waiters can share a
forced cleanup attempt. A timeout preserves unfinished tasks for a later wait.

Both listeners accept a leaf-first DER `certificateChain` and a 32-byte
Ed25519 `signingKey` seed. They validate the certificates and check that the
seed matches the leaf key before binding. To use a validated Ed25519, ECDSA P-256 or P-384,
or RSA-PSS identity, set `identity? := some identity`. This supplies both
the chain and key, so the legacy fields can be omitted.

For mutual TLS, set `clientAuth?` to a `Tls.Server.ClientAuthPolicy` with
the client trust store. The policy requires a client certificate by default.
Both listeners start the handshake deadline before refreshing the policy's
`now`. The `handshakeTimeoutMs` setting defaults to 10,000 ms and covers
the wait for ClientHello through the client's Finished message.

By default, `Http2.Client.TlsConfig` requires `trustAnchorsPEM` and either
`verificationName` or `serverName` to verify the server. For mutual TLS,
also supply a client certificate and key through its `identity` field.
`Grpc.Client.connectTls` requires `h2` before sending a client certificate.
An empty ALPN list defaults to `h2`. A custom list must include `h2`, and
the client offers only that protocol. Client identities require both chain
and hostname verification. The `insecureSkipVerification` option is for
development connections without a client identity.

Both servers negotiate AES-256-GCM, AES-128-GCM or ChaCha20-Poly1305.
They generate fresh key material for X25519MLKEM768, X25519, P-256 and P-384
and support HelloRetryRequest when a key share is missing. The
`//examples/lean_proto:note_grpcurl_tls_interop_test` target exercises
TLS 1.3 and ALPN `h2` with **grpcurl** and **OpenSSL `s_client`**.

TLS readers distinguish an authenticated `close_notify` from a bare TCP
EOF, which signals truncation. A unary call waiting for trailers reports
`UNAVAILABLE` on truncation. `Client.callRaw` and `Client.serverStreaming`
return typed transport failures during stream creation, send, half-close or finish.
`Grpc.Tls.Rest.connectionFailures` retains
the last 64 connection failures with the connection ID, stage and message,
including responses the TLS writer could not finish before the drain deadline.
Writer drain and socket shutdown are bounded. A blocked native write can
outlive that bound because the socket API lacks a hard close.

Server keepalive, cause-carrying teardown, connection registration, and the
graceful-shutdown drain have the same ownership semantics over plaintext and
TLS transports.

**Upstream cancellation boundary.** gRPC-owned transport waits use
`Grpc.Internal.safeTokenSelector` with `Http2.CancellationToken.cancel`
to resolve waiters outside the token mutex. The pinned
[`Http2/Tls/Session.lean`](https://github.com/pb64-lean/http2-lean/blob/5350b5c1be849925dad797f0bd4966588a3839ed/lean/Http2/Tls/Session.lean)
still constructs stock `Std.CancellationToken` selectors during handshakes,
application reads and writer-failure observation. On Lean 4.35.0 a racing
registration can resolve a waiter while holding the token mutex and deadlock
when selector cleanup re-enters it. These sites need an upstream `http2-lean`
fix. This repository applies no dependency patch.

## Interoperability status

The validation contract does not include the official gRPC interop suite or an
h2spec conformance run.

- `//examples/lean_proto:note_grpcurl_interop_test` drives the Lean server
  with **grpcurl** (grpc-go) over plaintext h2c: reflection `list`, then
  `describe` and RPC invocation resolved entirely from the server's embedded
  descriptors (no `-proto` or `-import-path` flags), including a message
  defined in an imported file, plus unary calls with enum/map/optional
  fields, `DEADLINE_EXCEEDED` via client deadline, error mapping, a 90 kB
  payload, and server-, client- and bidi-streaming calls. It is tagged
  `manual` and `requires-grpcurl`, so a bare `bazel test //...` skips it; CI
  runs it explicitly with grpcurl on `PATH` on pushes and on the weekly gate.
- `//examples/lean_proto:note_grpcurl_tls_interop_test` drives the same server
  through `Grpc.Server.serveTls` — TLS 1.3, ALPN `h2`, shared HTTP/2 transport,
  and the gRPC runtime — with **grpcurl** and **OpenSSL
  `s_client`**. It asserts `ALPN protocol: h2` and chain verification at the
  TLS layer (so a gRPC failure could not be mistaken for a TLS one), that a
  wrong `-servername` is rejected, then repeats the reflection-only
  `list`/`describe`/invoke flow, error mapping, a 90 kB payload that spans
  many 16 kB TLS records, and server-, client- and bidi-streaming over one
  encrypted connection. It is also `manual` and `requires-grpcurl`; CI runs it
  explicitly with grpcurl and openssl on pushes and on the weekly gate.
- Wire behaviors (trailers-only responses, percent-encoded `grpc-message`,
  `-bin` metadata, status mapping) follow the gRPC over HTTP/2 spec and are
  covered by the in-repo test suite.

## Building and testing

The root Bazel module resolves its unpublished module dependencies through
integrity-checked public archives, so no sibling checkout is required:

```sh
git clone "https://github.com/pb64-lean/grpc-lean"
cd grpc-lean
bazel test //... --lockfile_mode=error
```

Bazel 8.5 (`.bazelversion`) and **Nix** are required. The pinned `rules_lean`
archive supplies the Lean 4.35.0 toolchain through `@rules_lean//nix:toolchain.nix`.
The `lean-toolchain` selector names the same release for Lake and editor
portability. `lakefile.lean` is an IDE/LSP project model; Bazel remains the
authoritative build. The optional `tools/link-lean-nix-toolchain.sh` helper
exposes the Nix build under the local alias `rules-lean-grpc-nix-4.35` for
direct comparison or manual selection.

The root suite covers protobuf conformance and generated sources, all four
RPC shapes, flow control, cancellation and downstream propagation, connection
ownership, managed channels, TLS, REST and both assurance targets. It includes
a short unary handoff smoke test. To compare blocking and suspending handlers
with the same delayed resolver, run

```sh
bazel run //:unary_handoff_benchmark -- --clients 32 --workers 4 32 \
  --connections 0 1 4 --modes direct ready wait continuation cancellable \
  --delay 1 --warmup 40 --ms 3000 --repeat 5
```

Zero connections measures the local scheduler. Network trials use a separate
server process and report its CPU time and voluntary context switches per RPC.
On Linux, the driver also samples peak server threads. Add `--timeout 10S`
for timed RPCs.

The vendored modules and standalone PostgreSQL service are excluded from
`//...` by `.bazelignore`. Check the service from its own module root.

```sh
(cd examples/grpc_service && \
  bazel test --jobs=4 --lockfile_mode=error //lean:email_group_test && \
  bazel build --jobs=4 --lockfile_mode=error //lean:server)
```

### Consuming the Bazel modules

Use the same gRPC revision for all three modules, their dependency overrides
and the Lean toolchain. For the TLS features in this checkout, follow the
[service example](examples/grpc_service/MODULE.bazel) and adjust its three
`local_path_override` paths relative to your root module. This checkout pins
[`lean-common-utils` at `1127e34`](https://github.com/pb64-lean/lean-common-utils/tree/1127e3438dcabe2920224714008a75466d5ea123),
[`http2-lean` at `5350b5c`](https://github.com/pb64-lean/http2-lean/tree/5350b5c1be849925dad797f0bd4966588a3839ed)
and [`tls13-lean` at `025ec49`](https://github.com/pb64-lean/tls13-lean/tree/025ec49c68e3a6ef5f1745d3e3e52258b44a54c7).

Once the `v0.3.0` tag is available, download the archive and compute its
SHA-256 integrity value once.

```sh
curl -fL https://github.com/pb64-lean/grpc-lean/archive/refs/tags/v0.3.0.tar.gz \
  -o grpc-lean-0.3.0.tar.gz &&
  printf 'sha256-%s\n' "$(openssl dgst -sha256 -binary grpc-lean-0.3.0.tar.gz | openssl base64 -A)"
```

Add these declarations to your root `MODULE.bazel` and set `grpc_integrity`
to the value printed above.

```starlark
bazel_dep(name = "rules_lean_grpc", version = "0.3.0")
bazel_dep(name = "grpc_lean_protobuf", version = "0.3.0")
bazel_dep(name = "grpc_lean_protobuf_binary", version = "0.3.0")
bazel_dep(name = "rules_lean", version = "0.1.0")
bazel_dep(name = "rules_proto", version = "7.1.0")

grpc_urls = ["https://github.com/pb64-lean/grpc-lean/archive/refs/tags/v0.3.0.tar.gz"]
grpc_integrity = "<SHA-256 integrity value>"

archive_override(
    module_name = "rules_lean_grpc",
    urls = grpc_urls,
    strip_prefix = "grpc-lean-0.3.0",
    integrity = grpc_integrity,
)
archive_override(
    module_name = "grpc_lean_protobuf",
    urls = grpc_urls,
    strip_prefix = "grpc-lean-0.3.0/third_party/Lean-zh/protobuf",
    integrity = grpc_integrity,
)
archive_override(
    module_name = "grpc_lean_protobuf_binary",
    urls = grpc_urls,
    strip_prefix = "grpc-lean-0.3.0/third_party/Lean-zh/binary",
    integrity = grpc_integrity,
)
```

Bazel reads overrides only from the consumer's root module. Copy the
`archive_override` blocks for `rules_lean`, `lean-common-utils`, `http2-lean` and `tls13-lean` from
the [module definition](MODULE.bazel) into that module. Register the
Lean 4.35.0 toolchain from `@rules_lean_grpc//nix:toolchain.nix` as shown in
the [service example](examples/grpc_service/MODULE.bazel).

## Assurance and trusted boundary

Both assurance targets use `policy_mode = "exact"`. They compare the compiled
Lean environment with the declared inventories, including the names and types
of principal theorems. The only permitted proof axioms are `propext`,
`Classical.choice` and `Quot.sound`.

| Target | Modules | Principal theorems | Partial | Unsafe | `sorry` | Opaque | `@[extern]` | `@[implemented_by]` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `//:grpc_assurance` | 31 | 80 | 21 | 0 | 0 | 2 | 2 | 8 |
| `//:grpc_tls_assurance` | 4 | 0 | 2 | 0 | 0 | 0 | 0 | 0 |

The scopes overlap. The TLS audit covers `Grpc.Clock`, `Grpc.Internal.Async`,
`Grpc.Tls.ServerConfig` and `Grpc.Tls.Rest`. Both opaque and external entries
in the core audit are the same two zlib functions. The finite authorization
and unary ownership programs run in production with actual effect results.
The tests exercise socket I/O, scheduling and concurrency. The theorems
do not establish end-to-end correctness of the server loop or imported code.

- **Lean protocol code**: gRPC framing, metadata, status, dispatch, and the
  HTTP/2-to-gRPC integration are implemented here. Generic HTTP/2 and HPACK
  code is imported directly from `http2-lean` and covered by that module's own
  assurance targets. The I/O paths, dispatch, and concurrency are evidenced by
  the test suite described above.
- **Kernel-checked laws over the pure codecs and registry** (no `sorry`,
  no `native_decide`), covering a defined but incomplete set of properties:
  - `Grpc.Framing` — message-frame encode/decode inversion with residual
    bytes (`decodeAll_encode_append`), and that a successful size-limited
    decode never yields an oversized message (`decodeAllWithLimit_size_le`);
  - `Grpc.Protocol` — `grpc-timeout` render/parse (`Timeout.parse?_render`),
    including every duration a propagated deadline can produce
    (`Timeout.ofNanoseconds_bounds`, `Timeout.parse?_render_ofNanoseconds`),
    `grpc-message` percent-coding (`Percent.decode_encode`), and equivalence of
    the gzip acceptance check (`Headers.valueAcceptsGzipCandidate_eq_valueAcceptsGzip`);
  - `Grpc.Metadata` — base64 roundtrips behind `-bin` metadata
    (`Base64.decodeBytes_encodeBytes`, `…_encodeBytesUnpadded`);
  - `Grpc.Server` — registry well-formedness and lookup uniqueness;
  - `Grpc.Http2.Connection` — `defaultStreamWindow_admits_max_message`, the
    application-layer deadlock-freedom bound showing that a maximum-size gRPC
    message and its wire prefix fit in the configured receive window before
    credit-on-consume replenishment is required.

- **Channel ownership and configuration**. The `ChannelLease` and
  `ChannelInitialization` proofs cover admission, exclusive initialization,
  bounded retained sockets, and the conditions for finishing close. Other
  principals cover supervisor snapshots, cleanup inventory, generation
  retirement, endpoint TLS selection, deadline bounds and credential format.

- **Managed execution contracts**. `Registry.Authorization.acceptance_trace`
  requires resolver success followed by global authorization of the same
  request context and exact selected handler. `Authorization.committed_authorized`
  and `dispatch_enter_requires_authorization` in `Grpc.Http2.Connection` carry
  that result through ticket/metadata-checked atomic commit and publication to
  the actual handler-entry gate. `Authorization.Invocation.authorized` binds
  the production dispatch runner to that handler and context. Pure and
  effectful policies share this path. The `Grpc.CallLifecycle` kernel proves
  first-reason stability, single terminal publication, deadline and reset
  exclusion, and stale-ticket isolation. External retirement requires a join
  acknowledgment. The connection tests verify that cleanup joins the exact task.
  Direct dispatch APIs and caller-fabricated connection state are outside this
  managed-origin guarantee; resolver/authorizer effects are not handler events.
  `UnaryCall.Ownership.success_trace` and `terminal_acknowledged` certify the
  exact primitive call. `Lifecycle` bounds start/replay; its `Owned` contracts
  tie successful decoding and ordinary local cancellation to the task actually
  spawned for that call. Local cancellation requires `Call.cancelIfActive`'s
  atomic commit and joining that exact owner. `Call.cancelRecord?_committed`
  covers active calls without trailers. `Call.cancelActiveRecord?_committed`
  permits replacing peer trailers only for a valid OK while the request
  write is still pending.

  These safety contracts assume atomic mutex operations, faithful primitive
  results, promise/task identity and joins, non-reused managed stream IDs, and
  monotonic deadline/admission drivers. A normal `Primitives.finish` return,
  including an error status, must acknowledge terminal transport ownership.
  A failed task spawn must not leave a live owner without a returned handle.
  A cancellation-origin callback may report `true` only for its actual local
  terminal-state commit; the default reports no such evidence. The gate's
  uncancelled read is handler admission; later cancellation races admitted
  work. Erased execution evidence is constructed from actual callback outcomes;
  it does not prove the OS, networking primitives, policy soundness, or fairness.
  Nonterminating callbacks produce no completion. Eventual cleanup additionally
  needs cooperative completion/fairness, not a hard native cancellation bound.
- **C in the trusted computing base**: the only first-party C here is the zlib
  shim (`Zlib/shim/zlib_shim.c`, with an explicit output-size bound), which is
  what `//:grpc_assurance` confirms by allowing `@[extern]` only in
  `Zlib.Gzip` under this repository's audited module prefixes. The generic
  POSIX descriptor boundary is supplied and audited by `http2-lean`. TLS
  reaches HACL\*, BearSSL, Fiat Crypto and mlkem-native through the
  `tls13-lean` shim. The HACL\* cryptographic
  primitives themselves carry externally machine-verified correctness proofs;
  the shims and `@[extern]` bindings do not.
- **External dependencies**: `lean-common-utils`, `http2-lean`, `tls13-lean`, zlib (Bazel module), the vendored
  [Lean-zh/protobuf](https://github.com/Lean-zh/protobuf) runtime/plugin
  (Apache-2.0, `third_party/Lean-zh/`), grpc-proto's standard Health and
  Reflection schemas (Apache-2.0), and the Lean compiler/runtime.

## Bounded transport writers

Client and server `writerLimits` default to 8 MiB and 1024 items. Zero limits
are rejected before connecting or listening. Bounds cover all queued and
in-flight buffers. The plaintext server writer can send up to 16 already
queued buffers in FIFO order together. Each buffer stays charged until the
write completes. For a small fixed request with sufficient credit and space,
the client can send HEADERS and final DATA on one writer ticket. Incremental
calls retain separate writes.

Overflow fails the connection because HTTP/2 or HPACK state may already have
advanced. It wakes the retirement owner without re-entering a protocol mutex
from the producer. Pending acknowledgements receive errors promptly. Failure
or forced retirement discards queued buffers while preserving accounting for
native writes still in flight.

TLS charges ciphertext including record overhead; higher-level transports
should split large application writes into acknowledged record-sized chunks.
The pinned socket API cannot fully cancel an already-issued native send. The
200ms cleanup windows bound Lean waits only, not kernel/libuv buffer lifetime.
Tests use non-reading TCP peers to cover real writer stalls, bounded admission,
overflow/close ACK settlement, and fail-closed configuration validation.

Validate the pinned dependency graph with
`bazel test //... --lockfile_mode=error --jobs=4`.
For an editor/source check, use `lake build Grpc`. To work against local sibling
sources, use `lake --packages=lake-workspace.json build Grpc`.

## License

Apache-2.0. Vendored third-party code retains its own notices under
`third_party/`.
