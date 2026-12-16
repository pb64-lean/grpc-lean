module

public import Grpc.Protocol
public import Grpc.Execution
import Std.Async.Timer

public section

namespace Grpc

/-- Per-call hook used by a transport to retain the exact child currently
executing a deadline-controlled handler or stream receive.  A managed HTTP/2
transport also owns the deadline timer, multiplexing all active calls onto its
independent per-connection scheduler; standalone callers leave
`externalTimer` false and use the local native-timer fallback.  The returned
action releases a normally completed child.  A cancelled child stays
registered until the transport has emitted its terminal status and joins it. -/
structure DeadlineRuntime where
  externalTimer : Bool := false
  registerTask : Nat -> IO Unit -> IO Unit -> Std.Async.Async Unit -> IO (IO Unit)

abbrev UnaryHandler := UnaryRequest -> GrpcM UnaryResponse
abbrev ServerStreamingHandler := UnaryRequest -> GrpcM ServerStreamingResponse
abbrev ServerStreamingStreamHandler := UnaryRequest -> GrpcM ServerStreamingStreamResponse
abbrev ClientStreamingHandler := ClientStreamingRequest -> GrpcM UnaryResponse
abbrev ClientStreamingStreamHandler := ClientStreamingStreamRequest -> GrpcM UnaryResponse
abbrev BidirectionalStreamingHandler := ClientStreamingRequest -> GrpcM ServerStreamingResponse
abbrev BidirectionalStreamingStreamHandler :=
  ClientStreamingStreamRequest -> GrpcM ServerStreamingStreamResponse

abbrev TypedUnaryHandler (α β : Type) := α -> GrpcM β
abbrev TypedServerStreamingHandler (α β : Type) := α -> GrpcM (Array β)
abbrev TypedClientStreamingHandler (α β : Type) := Array α -> GrpcM β
abbrev TypedBidirectionalStreamingHandler (α β : Type) := Array α -> GrpcM (Array β)
abbrev TypedServerStreamingStreamHandler (α β : Type) := α -> GrpcM (MessageStream β)
abbrev TypedClientStreamingStreamHandler (α β : Type) := MessageStream α -> GrpcM β
abbrev TypedBidirectionalStreamingStreamHandler (α β : Type) :=
  MessageStream α -> GrpcM (MessageStream β)

/-- What a typed handler knows about the call it is serving, beyond the decoded
message: the method, the request metadata, and the deadline.

A raw handler reads these off its `UnaryRequest`/`ClientStreamingRequest`; a
typed handler is handed only the decoded message, so the `*WithContext`
registration variants pass this record alongside it.  `deadline` is the same
absolute instant the server enforces, so `context.remainingDeadline` is exactly
the time a downstream call may still take. -/
structure RequestContext where
  method : MethodName
  metadata : _root_.Http2.Headers
  timeout : Option Timeout := none
  /-- Absolute deadline on `IO.monoNanosNow`'s clock, or `none` when the
  request carried no `grpc-timeout`. -/
  deadline : Option Nat := none

namespace RequestContext

def ofUnaryRequest (request : UnaryRequest) : RequestContext :=
  {
    method := request.method,
    metadata := request.metadata,
    timeout := request.timeout,
    deadline := request.deadline
  }

def ofClientStreamingRequest (request : ClientStreamingRequest) : RequestContext :=
  {
    method := request.method,
    metadata := request.metadata,
    timeout := request.timeout,
    deadline := request.deadline
  }

def ofClientStreamingStreamRequest (request : ClientStreamingStreamRequest) :
    RequestContext :=
  {
    method := request.method,
    metadata := request.metadata,
    timeout := request.timeout,
    deadline := request.deadline
  }

/-- What is left of this call's deadline, ready to be sent as a downstream
`grpc-timeout` (see `Grpc.Deadline.Remaining`). -/
def remainingDeadline (context : RequestContext) : IO Deadline.Remaining :=
  Deadline.remaining? context.deadline

end RequestContext

/-- Typed handlers that also see the call's metadata and deadline.  These are
additive: `TypedUnaryHandler` and friends keep their shapes, and generated
service code is unaffected. -/
abbrev TypedUnaryContextHandler (α β : Type) := RequestContext -> α -> GrpcM β
abbrev TypedServerStreamingContextHandler (α β : Type) :=
  RequestContext -> α -> GrpcM (Array β)
abbrev TypedClientStreamingContextHandler (α β : Type) :=
  RequestContext -> Array α -> GrpcM β
abbrev TypedBidirectionalStreamingContextHandler (α β : Type) :=
  RequestContext -> Array α -> GrpcM (Array β)
abbrev TypedServerStreamingStreamContextHandler (α β : Type) :=
  RequestContext -> α -> GrpcM (MessageStream β)
abbrev TypedClientStreamingStreamContextHandler (α β : Type) :=
  RequestContext -> MessageStream α -> GrpcM β
abbrev TypedBidirectionalStreamingStreamContextHandler (α β : Type) :=
  RequestContext -> MessageStream α -> GrpcM (MessageStream β)

/-- A value established from authenticated request metadata.  The constructor
is private: application handlers can inspect `value`, but only grpc-lean's
request-authentication registration path can mint the capability. -/
structure Authenticated (α : Type) where
  private mk ::
  value : α

/-- Resolve an application principal from a completed request header block.
Pure authenticators run inline; effectful authenticators participate in the
call's cancellation and deadline lifecycle. -/
inductive RequestAuthenticator (α : Type) where
  | pure (authenticate : _root_.Http2.Headers -> Except Status α)
  | effectful (authenticate : _root_.Http2.Headers -> GrpcM α)

/--
The seven RPC shapes a registered method handler may have.  The `*Stream`
shapes consume or produce incremental `MessageStream`s; the others use
aggregate request/response values.
-/
inductive RpcShape where
  | unary
  | serverStreaming
  | serverStreamingStream
  | clientStreaming
  | clientStreamingStream
  | bidirectionalStreaming
  | bidirectionalStreamingStream
  deriving Repr, DecidableEq, Inhabited

/--
The handler type for each RPC shape.  Indexing handlers by shape lets a
registry entry carry exactly one correctly shaped handler, so shape agreement
between registration, authorization, and dispatch is structural rather than a
runtime check.
-/
@[expose] def Handler : RpcShape -> Type
  | .unary => UnaryHandler
  | .serverStreaming => ServerStreamingHandler
  | .serverStreamingStream => ServerStreamingStreamHandler
  | .clientStreaming => ClientStreamingHandler
  | .clientStreamingStream => ClientStreamingStreamHandler
  | .bidirectionalStreaming => BidirectionalStreamingHandler
  | .bidirectionalStreamingStream => BidirectionalStreamingStreamHandler

/-- Method-local resolution of the handler selected at `END_HEADERS`.  An
authenticated registration uses this resolver to capture its authenticated
principal in the exact handler that later receives request DATA. -/
inductive RequestHeaderHandlerResolver (shape : RpcShape) where
  | registered
  | pure (resolve : _root_.Http2.Headers -> Except Status (Handler shape))
  | effectful (resolve : _root_.Http2.Headers -> GrpcM (Handler shape))

namespace RequestHeaderHandlerResolver

def isEffectful : RequestHeaderHandlerResolver shape -> Bool
  | .effectful _ => true
  | _ => false

end RequestHeaderHandlerResolver

/-- A registered RPC method: a name, a shape, and a handler of exactly that
shape.  A handler of the wrong shape for the entry is unrepresentable. -/
structure MethodEntry where
  name : MethodName
  shape : RpcShape
  handler : Handler shape
  /-- A shape-preserving handler resolver local to this method.  The default
  retains the historical registered-handler fast path. -/
  requestHeaderHandlerResolver :
    optParam (RequestHeaderHandlerResolver shape) (.registered) := .registered

/-- The handler of `entry` at `shape`, when `entry` has that shape. -/
def MethodEntry.handlerFor? (entry : MethodEntry) (shape : RpcShape) :
    Option (Handler shape) :=
  if h : entry.shape = shape then some (h ▸ entry.handler) else none

/--
The result of authorizing a completed request header block against the
registry entry resolved for the request method.  `accept` must supply a
handler of the entry's exact shape — usually `entry.handler`, or a capability
handler that captures authorization state resolved from those headers.
Capturing the state in a handler avoids global/task-local side channels and
ensures dispatch uses the exact object that was authorized before the request
body was read.  Because the result is indexed by the entry, an accepted
handler of the wrong shape is unrepresentable and dispatch needs no runtime
shape check.
-/
inductive AuthorizationResult (entry : MethodEntry) where
  | reject (status : Status)
  | accept (handler : Handler entry.shape)

/-- Accept the entry's registered handler unchanged. -/
def AuthorizationResult.acceptRegistered (entry : MethodEntry) :
    AuthorizationResult entry :=
  .accept entry.handler

/-- A bounded, non-blocking request-header authorizer.  Its accepted handler
remains indexed by the looked-up entry's exact RPC shape, just like the
effectful authorizer below. -/
abbrev PureRequestHeaderAuthorizer :=
  (entry : MethodEntry) -> _root_.Http2.Headers -> AuthorizationResult entry

/--
Request-header authorization runs after gRPC method/header validation and
method lookup, and before request DATA is accumulated or framed.  It may
perform `IO` (for example, a mutex-protected live-session lookup); callers
should keep it bounded because the connection preserves request ordering
while it runs.  Throwing a `Status` is equivalent to returning `.reject`.
-/
abbrev RequestHeaderAuthorizer :=
  (entry : MethodEntry) -> _root_.Http2.Headers -> GrpcM (AuthorizationResult entry)

/-- A shape-preserving interceptor applied to the effective handler after
method-local resolution and registry-global request authorization. -/
abbrev HandlerInterceptor :=
  (entry : MethodEntry) -> Handler entry.shape -> Handler entry.shape

/-- Registration rejected because the method name is already registered. -/
structure DuplicateMethod where
  name : MethodName
  deriving Repr, DecidableEq

structure Registry where
  maxReceiveMessageSize : Option Nat := some Message.defaultMaxDecompressedSize
  maxSendMessageSize : Option Nat := some Message.defaultMaxDecompressedSize
  /-- Whether responses may use gzip when the peer advertises it. Request
  decompression remains available independently. -/
  enableResponseCompression : Bool := true
  private pureRequestHeaderAuthorizer : Option PureRequestHeaderAuthorizer := none
  private requestHeaderAuthorizer : RequestHeaderAuthorizer := fun entry _ =>
    pure (.accept entry.handler)
  private handlerInterceptors : Array HandlerInterceptor := #[]
  entries : Array MethodEntry := #[]
  /-- Lets the transport keep the zero-overhead registered-handler fast path
  while deadline-racing only user-installed authorization IO. -/
  private customRequestHeaderAuthorizer : Bool := false

namespace Registry

def empty : Registry := {}

def withMaxReceiveMessageSize (registry : Registry) (size : Nat) : Registry :=
  { registry with maxReceiveMessageSize := some size }

def withMaxSendMessageSize (registry : Registry) (size : Nat) : Registry :=
  { registry with maxSendMessageSize := some size }

/-- Enable or disable negotiated response compression for every registered
method. Disabling it does not change accepted request encodings. -/
def withResponseCompression (registry : Registry) (enabled : Bool) : Registry :=
  { registry with enableResponseCompression := enabled }

/-- Install the callback that authorizes complete request headers. -/
def withRequestHeaderAuthorizer (registry : Registry)
    (authorizer : RequestHeaderAuthorizer) : Registry :=
  {
    registry with
    pureRequestHeaderAuthorizer := none,
    requestHeaderAuthorizer := authorizer,
    customRequestHeaderAuthorizer := true
  }

/-- Install a bounded pure callback that authorizes complete request headers.
Pure callbacks run inline and must not block or perform hidden effects. -/
def withPureRequestHeaderAuthorizer (registry : Registry)
    (authorizer : PureRequestHeaderAuthorizer) : Registry :=
  {
    registry with
    pureRequestHeaderAuthorizer := some authorizer,
    requestHeaderAuthorizer := fun entry metadata => pure (authorizer entry metadata),
    customRequestHeaderAuthorizer := false
  }

/-- Append an interceptor for the effective handler selected for each call.
Unlike rewriting `entry.handler` with `mapEntries`, this also wraps handlers
created by method-local authentication or a global header authorizer. -/
def withHandlerInterceptor (registry : Registry)
    (interceptor : HandlerInterceptor) : Registry :=
  { registry with handlerInterceptors := registry.handlerInterceptors.push interceptor }

/-- Whether header authorization contains user IO that must share the call's
deadline.  The backing fields are private so installing a callback cannot
silently bypass this invariant; use `withRequestHeaderAuthorizer` or
`withPureRequestHeaderAuthorizer`. -/
def usesCustomRequestHeaderAuthorizer (registry : Registry) : Bool :=
  registry.customRequestHeaderAuthorizer

/-- The installed bounded pure authorizer, when authorization can run inline
without entering the effectful task/cancellation lifecycle. -/
def pureRequestHeaderAuthorizer? (registry : Registry) :
    Option PureRequestHeaderAuthorizer :=
  registry.pureRequestHeaderAuthorizer

/-- Whether resolving this entry requires user `IO`.  This is entry-aware:
effectful method authentication does not move unrelated methods off the pure
header path. -/
def usesEffectfulRequestHeaderResolution (registry : Registry)
    (entry : MethodEntry) : Bool :=
  registry.customRequestHeaderAuthorizer ||
    entry.requestHeaderHandlerResolver.isEffectful

/-- Apply the registered shape-preserving wrappers to an accepted handler. -/
def interceptHandler (registry : Registry) (entry : MethodEntry)
    (handler : Handler entry.shape) : Handler entry.shape :=
  registry.handlerInterceptors.foldl (fun handler interceptor =>
    interceptor entry handler) handler

private def authorizePureResolvedHandler (registry : Registry) (entry : MethodEntry)
    (metadata : _root_.Http2.Headers) (handler : Handler entry.shape) : AuthorizationResult entry :=
  let resolvedEntry := {
    entry with
    handler := handler
    requestHeaderHandlerResolver := .registered
  }
  let globalDecision := match registry.pureRequestHeaderAuthorizer with
    | some authorizer => authorizer resolvedEntry metadata
    | none => AuthorizationResult.acceptRegistered resolvedEntry
  match globalDecision with
  | .reject status => .reject status
  | .accept handler => .accept (registry.interceptHandler entry handler)

/-- The complete bounded-pure resolver for one entry, when both its local
resolver and the registry-global authorizer are pure. -/
def pureRequestHeaderAuthorizerFor? (registry : Registry) (entry : MethodEntry) :
    Option (_root_.Http2.Headers -> AuthorizationResult entry) :=
  if registry.customRequestHeaderAuthorizer then
    none
  else
    match entry.requestHeaderHandlerResolver with
    | .registered =>
        match registry.pureRequestHeaderAuthorizer with
        | none => none
        | some _ => some fun metadata =>
            registry.authorizePureResolvedHandler entry metadata entry.handler
    | .pure resolve => some fun metadata =>
        match resolve metadata with
        | .error status => .reject status
        | .ok handler => registry.authorizePureResolvedHandler entry metadata handler
    | .effectful _ => none

namespace Authorization

inductive Command (entry : MethodEntry) where
  | resolve (metadata : _root_.Http2.Headers)
  | authorize (metadata : _root_.Http2.Headers) (resolved : Handler entry.shape)

@[expose] def Command.Return (entry : MethodEntry) : Command entry → Type
  | .resolve _ => Handler entry.shape
  | .authorize _ _ => AuthorizationResult entry

@[expose] def Outcome {entry : MethodEntry} (command : Command entry) :=
  Except Status (command.Return entry)

/-- This finite program is the managed header-authorization implementation.
Both bounded-pure and effectful callbacks use the same ordered decisions. -/
def program (registry : Registry) (entry : MethodEntry) (metadata : _root_.Http2.Headers) :
    Execution.Program (Command entry) Outcome (Except Status (AuthorizationResult entry)) :=
  .call (.resolve metadata) fun
    | .error status => .done (.error status)
    | .ok resolved => .call (.authorize metadata resolved) fun
        | .error status => .done (.error status)
        | .ok (.reject status) => .done (.ok (.reject status))
        | .ok (.accept selected) =>
            .done (.ok (.accept (registry.interceptHandler entry selected)))

/-- Acceptance requires a successful actual resolver result followed by the
global authorizer's acceptance of that resolved handler. Interceptors wrap
exactly the accepted handler, and do not authorize a rejected request. -/
theorem acceptance_trace {registry : Registry} {entry : MethodEntry}
    {metadata : _root_.Http2.Headers}
    {trace : List (Execution.Event (Command entry) Outcome)}
    {handler : Handler entry.shape}
    (executed : Execution.Executes (program registry entry metadata) trace (.ok (.accept handler))) :
    ∃ resolved selected, handler = interceptHandler registry entry selected ∧
      trace = [⟨.resolve metadata, .ok resolved⟩,
        ⟨.authorize metadata resolved, .ok (.accept selected)⟩] := by
  cases executed with
  | call executed =>
      rename_i outcome
      cases outcome with
      | error status => cases executed
      | ok resolved =>
          cases executed with
          | call executed =>
              rename_i outcome
              cases outcome with
              | error status => cases executed
              | ok decision =>
                  cases decision with
                  | reject status => cases executed
                  | accept selected =>
                      cases executed
                      exact ⟨resolved, selected, rfl, rfl⟩

@[expose] def Decision (registry : Registry) (entry : MethodEntry)
    (metadata : _root_.Http2.Headers) :=
  { decision : AuthorizationResult entry // ∃ trace,
    Execution.Executes (program registry entry metadata) trace (.ok decision) }

/-- An accepted handler with its exact request-header decision evidence. -/
structure Acceptance (registry : Registry) (entry : MethodEntry)
    (metadata : _root_.Http2.Headers) where
  handler : Handler entry.shape
  accepted : ∃ trace, Execution.Executes (program registry entry metadata)
    trace (.ok (.accept handler))

@[expose] def Acceptance.selectedEntry (acceptance : Acceptance registry entry metadata) : MethodEntry :=
  { entry with handler := acceptance.handler, requestHeaderHandlerResolver := .registered }

private def invoke (registry : Registry) (entry : MethodEntry)
    (command : Command entry) : IO (Outcome command) :=
  match command with
  | .resolve metadata =>
      match entry.requestHeaderHandlerResolver with
      | .registered => pure (.ok entry.handler)
      | .pure resolve => pure (resolve metadata)
      | .effectful resolve => (resolve metadata).run
  | .authorize metadata resolved =>
      do
        match ← (registry.requestHeaderAuthorizer
            { entry with handler := resolved, requestHeaderHandlerResolver := .registered }
            metadata).run with
        | .error status => pure (.error status)
        | .ok (.reject status) => pure (.ok (.reject status))
        | .ok (.accept selected) => pure (.ok (.accept selected))

end Authorization

/-- The returned decision carries erased evidence of actual callback outcomes.
Callback exceptions and rejected resolutions do not create an acceptance. -/
def authorizeRequestHeadersCertified (registry : Registry) (entry : MethodEntry)
    (metadata : _root_.Http2.Headers) : GrpcM (Authorization.Decision registry entry metadata) :=
  ExceptT.mk do
    let completion ← (Authorization.program registry entry metadata).interpret
      (Authorization.invoke registry entry)
    match completion with
    | ⟨.error status, _⟩ => pure (.error status)
    | ⟨.ok decision, evidence⟩ => pure (.ok ⟨decision, evidence⟩)

/-- Run method-local handler resolution, the installed registry-global
authorizer, and effective-handler interceptors, in that order. -/
def authorizeRequestHeaders (registry : Registry) (entry : MethodEntry)
    (metadata : _root_.Http2.Headers) : GrpcM (AuthorizationResult entry) := do
  pure (← registry.authorizeRequestHeadersCertified entry metadata).val

/-- Append a method entry.  Lookup is first-match-wins, so an entry never
shadows an earlier registration of the same name. -/
def register (registry : Registry) (entry : MethodEntry) : Registry :=
  { registry with entries := registry.entries.push entry }

/-- Registration that rejects duplicate method names instead of appending a
shadowed entry.  `Registry.WellFormed` is preserved by construction. -/
def registerChecked (registry : Registry) (entry : MethodEntry) :
    Except DuplicateMethod Registry :=
  match registry.entries.find? (fun existing => existing.name == entry.name) with
  | some _ => .error { name := entry.name }
  | none => .ok (registry.register entry)

private def firstUnavailableMethod? (registry : Registry) :
    List MethodName -> List MethodName -> Option MethodName
  | [], _ => none
  | name :: remaining, seen =>
      if registry.entries.any (fun entry => entry.name == name) || seen.contains name then
        some name
      else
        firstUnavailableMethod? registry remaining (name :: seen)

/-- Check that every method in a prospective registration batch is absent
from this registry and occurs only once in the batch.  Success returns the
unchanged registry so generated service registration can preflight its whole
method set before applying a pure append pipeline. -/
def ensureMethodsAvailable (registry : Registry) (names : Array MethodName) :
    Except DuplicateMethod Registry :=
  match firstUnavailableMethod? registry names.toList [] with
  | some name => .error { name := name }
  | none => .ok registry

/-- Transform every registered entry, keeping the installed request-header
authorizer and its custom flag intact.  This is useful for structural entry
changes and for wrapping registered fallback handlers.  To wrap the effective
handler selected by method-local authentication or global authorization, use
`withHandlerInterceptor`.  Mapping keeps
registration order and entry count, so first-match-wins lookup resolves the
same position as before.  `Registry.WellFormed` (name uniqueness) is
preserved when `f` preserves each entry's `name`
(`Registry.mapEntries_wellFormed`). -/
def mapEntries (registry : Registry) (f : MethodEntry -> MethodEntry) : Registry :=
  { registry with entries := registry.entries.map f }

def registerUnary (registry : Registry) (name : MethodName) (handler : UnaryHandler) : Registry :=
  registry.register { name := name, shape := .unary, handler := handler }

def registerServerStreaming (registry : Registry) (name : MethodName)
    (handler : ServerStreamingHandler) : Registry :=
  registry.register { name := name, shape := .serverStreaming, handler := handler }

def registerServerStreamingStream (registry : Registry) (name : MethodName)
    (handler : ServerStreamingStreamHandler) : Registry :=
  registry.register { name := name, shape := .serverStreamingStream, handler := handler }

def registerClientStreaming (registry : Registry) (name : MethodName)
    (handler : ClientStreamingHandler) : Registry :=
  registry.register { name := name, shape := .clientStreaming, handler := handler }

def registerClientStreamingStream (registry : Registry) (name : MethodName)
    (handler : ClientStreamingStreamHandler) : Registry :=
  registry.register { name := name, shape := .clientStreamingStream, handler := handler }

def registerBidirectionalStreaming (registry : Registry) (name : MethodName)
    (handler : BidirectionalStreamingHandler) : Registry :=
  registry.register { name := name, shape := .bidirectionalStreaming, handler := handler }

def registerBidirectionalStreamingStream (registry : Registry) (name : MethodName)
    (handler : BidirectionalStreamingStreamHandler) : Registry :=
  registry.register { name := name, shape := .bidirectionalStreamingStream, handler := handler }

private def unauthenticatedHandler : (shape : RpcShape) -> Handler shape
  | .unary => fun _ =>
      throw (Status.error .unauthenticated
        "authenticated method was dispatched without resolving request headers")
  | .serverStreaming => fun _ =>
      throw (Status.error .unauthenticated
        "authenticated method was dispatched without resolving request headers")
  | .serverStreamingStream => fun _ =>
      throw (Status.error .unauthenticated
        "authenticated method was dispatched without resolving request headers")
  | .clientStreaming => fun _ =>
      throw (Status.error .unauthenticated
        "authenticated method was dispatched without resolving request headers")
  | .clientStreamingStream => fun _ =>
      throw (Status.error .unauthenticated
        "authenticated method was dispatched without resolving request headers")
  | .bidirectionalStreaming => fun _ =>
      throw (Status.error .unauthenticated
        "authenticated method was dispatched without resolving request headers")
  | .bidirectionalStreamingStream => fun _ =>
      throw (Status.error .unauthenticated
        "authenticated method was dispatched without resolving request headers")

private def authenticatedHandlerResolver (authenticator : RequestAuthenticator principal)
    (handler : Authenticated principal -> Handler shape) :
    RequestHeaderHandlerResolver shape :=
  match authenticator with
  | .pure authenticate => .pure fun metadata =>
      (authenticate metadata).map fun principal => handler ⟨principal⟩
  | .effectful authenticate => .effectful fun metadata => do
      let principal ← authenticate metadata
      pure (handler ⟨principal⟩)

private def authenticatedMethodEntry (name : MethodName) (shape : RpcShape)
    (authenticator : RequestAuthenticator principal)
    (handler : Authenticated principal -> Handler shape) : MethodEntry := {
  name := name
  shape := shape
  handler := unauthenticatedHandler shape
  requestHeaderHandlerResolver := authenticatedHandlerResolver authenticator handler
}

/-- Register a shape-indexed handler whose effective implementation is created
only after its request metadata authenticates successfully.  The registered
raw handler is deliberately fail-closed. -/
def registerAuthenticated (registry : Registry) (name : MethodName) (shape : RpcShape)
    (authenticator : RequestAuthenticator principal)
    (handler : Authenticated principal -> Handler shape) : Registry :=
  registry.register (authenticatedMethodEntry name shape authenticator handler)

/-- Checked authenticated registration.  A duplicate leaves the input
registry unchanged and returns the colliding method name. -/
def registerAuthenticatedChecked (registry : Registry) (name : MethodName) (shape : RpcShape)
    (authenticator : RequestAuthenticator principal)
    (handler : Authenticated principal -> Handler shape) : Except DuplicateMethod Registry :=
  registry.registerChecked (authenticatedMethodEntry name shape authenticator handler)

/-- Register an authenticated unary protobuf codec handler with request
context. Authentication completes at `END_HEADERS`, before decoding DATA. -/
def registerAuthenticatedUnaryCodecWithContext [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> α -> GrpcM β) : Registry :=
  registry.registerAuthenticated name .unary authenticator fun principal request => do
    let input ← GrpcM.ofExcept <|
      match decode request.data with
      | .ok value => .ok value
      | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let output ← handler (RequestContext.ofUnaryRequest request) principal input
    let data ← GrpcM.ofExcept <|
      match encode output with
      | .ok value => .ok value
      | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure { metadata := _root_.Http2.Headers.empty, data := data, status := Status.ok }

def registerAuthenticatedUnaryCodec [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> α -> GrpcM β) : Registry :=
  registry.registerAuthenticatedUnaryCodecWithContext name authenticator decode encode
    (fun _ principal input => handler principal input)

def registerAuthenticatedServerStreamingCodecWithContext [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> α -> GrpcM (Array β)) : Registry :=
  registry.registerAuthenticated name .serverStreaming authenticator fun principal request => do
    let input ← GrpcM.ofExcept <|
      match decode request.data with
      | .ok value => .ok value
      | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let outputs ← handler (RequestContext.ofUnaryRequest request) principal input
    let messages ← outputs.mapM fun output =>
      GrpcM.ofExcept <|
        match encode output with
        | .ok value => .ok value
        | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure { metadata := _root_.Http2.Headers.empty, messages := messages, status := Status.ok }

def registerAuthenticatedServerStreamingCodec [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> α -> GrpcM (Array β)) : Registry :=
  registry.registerAuthenticatedServerStreamingCodecWithContext name authenticator decode encode
    (fun _ principal input => handler principal input)

def registerAuthenticatedServerStreamingStreamCodecWithContext [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> α ->
      GrpcM (MessageStream β)) : Registry :=
  registry.registerAuthenticated name .serverStreamingStream authenticator fun principal request => do
    let input ← GrpcM.ofExcept <|
      match decode request.data with
      | .ok value => .ok value
      | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let outputs ← handler (RequestContext.ofUnaryRequest request) principal input
    let messages := outputs.mapM fun output =>
      GrpcM.ofExcept <|
        match encode output with
        | .ok value => .ok value
        | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure { metadata := _root_.Http2.Headers.empty, messages := messages, status := Status.ok }

def registerAuthenticatedServerStreamingStreamCodec [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> α -> GrpcM (MessageStream β)) : Registry :=
  registry.registerAuthenticatedServerStreamingStreamCodecWithContext
    name authenticator decode encode (fun _ principal input => handler principal input)

def registerAuthenticatedClientStreamingCodecWithContext [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> Array α -> GrpcM β) : Registry :=
  registry.registerAuthenticated name .clientStreaming authenticator fun principal request => do
    let inputs ← request.messages.mapM fun message =>
      GrpcM.ofExcept <|
        match decode message with
        | .ok value => .ok value
        | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let output ← handler (RequestContext.ofClientStreamingRequest request) principal inputs
    let data ← GrpcM.ofExcept <|
      match encode output with
      | .ok value => .ok value
      | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure { metadata := _root_.Http2.Headers.empty, data := data, status := Status.ok }

def registerAuthenticatedClientStreamingCodec [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> Array α -> GrpcM β) : Registry :=
  registry.registerAuthenticatedClientStreamingCodecWithContext name authenticator decode encode
    (fun _ principal input => handler principal input)

def registerAuthenticatedClientStreamingStreamCodecWithContext [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> MessageStream α -> GrpcM β) :
    Registry :=
  registry.registerAuthenticated name .clientStreamingStream authenticator fun principal request => do
    let inputs := request.messages.mapM fun message =>
      GrpcM.ofExcept <|
        match decode message with
        | .ok value => .ok value
        | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let output ← handler
      (RequestContext.ofClientStreamingStreamRequest request) principal inputs
    let data ← GrpcM.ofExcept <|
      match encode output with
      | .ok value => .ok value
      | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure { metadata := _root_.Http2.Headers.empty, data := data, status := Status.ok }

def registerAuthenticatedClientStreamingStreamCodec [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> MessageStream α -> GrpcM β) : Registry :=
  registry.registerAuthenticatedClientStreamingStreamCodecWithContext
    name authenticator decode encode (fun _ principal input => handler principal input)

def registerAuthenticatedBidirectionalStreamingCodecWithContext [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> Array α ->
      GrpcM (Array β)) : Registry :=
  registry.registerAuthenticated name .bidirectionalStreaming authenticator fun principal request => do
    let inputs ← request.messages.mapM fun message =>
      GrpcM.ofExcept <|
        match decode message with
        | .ok value => .ok value
        | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let outputs ← handler (RequestContext.ofClientStreamingRequest request) principal inputs
    let messages ← outputs.mapM fun output =>
      GrpcM.ofExcept <|
        match encode output with
        | .ok value => .ok value
        | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure { metadata := _root_.Http2.Headers.empty, messages := messages, status := Status.ok }

def registerAuthenticatedBidirectionalStreamingCodec [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> Array α -> GrpcM (Array β)) : Registry :=
  registry.registerAuthenticatedBidirectionalStreamingCodecWithContext
    name authenticator decode encode (fun _ principal input => handler principal input)

def registerAuthenticatedBidirectionalStreamingStreamCodecWithContext [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> MessageStream α ->
      GrpcM (MessageStream β)) : Registry :=
  registry.registerAuthenticated name .bidirectionalStreamingStream authenticator
      fun principal request => do
    let inputs := request.messages.mapM fun message =>
      GrpcM.ofExcept <|
        match decode message with
        | .ok value => .ok value
        | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let outputs ← handler
      (RequestContext.ofClientStreamingStreamRequest request) principal inputs
    let messages := outputs.mapM fun output =>
      GrpcM.ofExcept <|
        match encode output with
        | .ok value => .ok value
        | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure { metadata := _root_.Http2.Headers.empty, messages := messages, status := Status.ok }

def registerAuthenticatedBidirectionalStreamingStreamCodec [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> MessageStream α ->
      GrpcM (MessageStream β)) : Registry :=
  registry.registerAuthenticatedBidirectionalStreamingStreamCodecWithContext
    name authenticator decode encode (fun _ principal input => handler principal input)

private def checkedAuthenticatedCodecRegistration (registry : Registry)
    (name : MethodName) (register : Registry -> Registry) : Except DuplicateMethod Registry :=
  (registry.ensureMethodsAvailable #[name]).map fun _ => register registry

def registerAuthenticatedUnaryCodecWithContextChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> α -> GrpcM β) :
    Except DuplicateMethod Registry :=
  checkedAuthenticatedCodecRegistration registry name fun registry =>
    registry.registerAuthenticatedUnaryCodecWithContext
      name authenticator decode encode handler

def registerAuthenticatedUnaryCodecChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> α -> GrpcM β) :
    Except DuplicateMethod Registry :=
  registry.registerAuthenticatedUnaryCodecWithContextChecked
    name authenticator decode encode (fun _ principal input => handler principal input)

def registerAuthenticatedServerStreamingCodecWithContextChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> α -> GrpcM (Array β)) :
    Except DuplicateMethod Registry :=
  checkedAuthenticatedCodecRegistration registry name fun registry =>
    registry.registerAuthenticatedServerStreamingCodecWithContext
      name authenticator decode encode handler

def registerAuthenticatedServerStreamingCodecChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> α -> GrpcM (Array β)) :
    Except DuplicateMethod Registry :=
  registry.registerAuthenticatedServerStreamingCodecWithContextChecked
    name authenticator decode encode (fun _ principal input => handler principal input)

def registerAuthenticatedServerStreamingStreamCodecWithContextChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> α ->
      GrpcM (MessageStream β)) : Except DuplicateMethod Registry :=
  checkedAuthenticatedCodecRegistration registry name fun registry =>
    registry.registerAuthenticatedServerStreamingStreamCodecWithContext
      name authenticator decode encode handler

def registerAuthenticatedServerStreamingStreamCodecChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> α -> GrpcM (MessageStream β)) :
    Except DuplicateMethod Registry :=
  registry.registerAuthenticatedServerStreamingStreamCodecWithContextChecked
    name authenticator decode encode (fun _ principal input => handler principal input)

def registerAuthenticatedClientStreamingCodecWithContextChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> Array α -> GrpcM β) :
    Except DuplicateMethod Registry :=
  checkedAuthenticatedCodecRegistration registry name fun registry =>
    registry.registerAuthenticatedClientStreamingCodecWithContext
      name authenticator decode encode handler

def registerAuthenticatedClientStreamingCodecChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> Array α -> GrpcM β) :
    Except DuplicateMethod Registry :=
  registry.registerAuthenticatedClientStreamingCodecWithContextChecked
    name authenticator decode encode (fun _ principal input => handler principal input)

def registerAuthenticatedClientStreamingStreamCodecWithContextChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> MessageStream α -> GrpcM β) :
    Except DuplicateMethod Registry :=
  checkedAuthenticatedCodecRegistration registry name fun registry =>
    registry.registerAuthenticatedClientStreamingStreamCodecWithContext
      name authenticator decode encode handler

def registerAuthenticatedClientStreamingStreamCodecChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> MessageStream α -> GrpcM β) :
    Except DuplicateMethod Registry :=
  registry.registerAuthenticatedClientStreamingStreamCodecWithContextChecked
    name authenticator decode encode (fun _ principal input => handler principal input)

def registerAuthenticatedBidirectionalStreamingCodecWithContextChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> Array α ->
      GrpcM (Array β)) : Except DuplicateMethod Registry :=
  checkedAuthenticatedCodecRegistration registry name fun registry =>
    registry.registerAuthenticatedBidirectionalStreamingCodecWithContext
      name authenticator decode encode handler

def registerAuthenticatedBidirectionalStreamingCodecChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> Array α -> GrpcM (Array β)) :
    Except DuplicateMethod Registry :=
  registry.registerAuthenticatedBidirectionalStreamingCodecWithContextChecked
    name authenticator decode encode (fun _ principal input => handler principal input)

def registerAuthenticatedBidirectionalStreamingStreamCodecWithContextChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : RequestContext -> Authenticated principal -> MessageStream α ->
      GrpcM (MessageStream β)) : Except DuplicateMethod Registry :=
  checkedAuthenticatedCodecRegistration registry name fun registry =>
    registry.registerAuthenticatedBidirectionalStreamingStreamCodecWithContext
      name authenticator decode encode handler

def registerAuthenticatedBidirectionalStreamingStreamCodecChecked [ToString ε]
    (registry : Registry) (name : MethodName)
    (authenticator : RequestAuthenticator principal)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : Authenticated principal -> MessageStream α ->
      GrpcM (MessageStream β)) : Except DuplicateMethod Registry :=
  registry.registerAuthenticatedBidirectionalStreamingStreamCodecWithContextChecked
    name authenticator decode encode (fun _ principal input => handler principal input)

def registerUnaryCodecWithContext [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedUnaryContextHandler α β) : Registry :=
  registry.registerUnary name fun request => do
    let input ← GrpcM.ofExcept <|
      match decode request.data with
      | .ok value => .ok value
      | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let output ← handler (RequestContext.ofUnaryRequest request) input
    let data ← GrpcM.ofExcept <|
      match encode output with
      | .ok value => .ok value
      | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure {
      metadata := _root_.Http2.Headers.empty,
      data := data,
      status := Status.ok
    }

def registerUnaryCodec [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedUnaryHandler α β) : Registry :=
  registry.registerUnaryCodecWithContext name decode encode (fun _ input => handler input)

def registerServerStreamingCodecWithContext [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedServerStreamingContextHandler α β) : Registry :=
  registry.registerServerStreaming name fun request => do
    let input ← GrpcM.ofExcept <|
      match decode request.data with
      | .ok value => .ok value
      | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let outputs ← handler (RequestContext.ofUnaryRequest request) input
    let messages ← outputs.mapM fun output =>
      GrpcM.ofExcept <|
        match encode output with
        | .ok value => .ok value
        | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure {
      metadata := _root_.Http2.Headers.empty,
      messages := messages,
      status := Status.ok
    }

def registerServerStreamingCodec [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedServerStreamingHandler α β) : Registry :=
  registry.registerServerStreamingCodecWithContext name decode encode (fun _ input => handler input)

def registerServerStreamingStreamCodecWithContext [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedServerStreamingStreamContextHandler α β) : Registry :=
  registry.registerServerStreamingStream name fun request => do
    let input ← GrpcM.ofExcept <|
      match decode request.data with
      | .ok value => .ok value
      | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let outputs ← handler (RequestContext.ofUnaryRequest request) input
    let messages := outputs.mapM fun output =>
      GrpcM.ofExcept <|
        match encode output with
        | .ok value => .ok value
        | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure {
      metadata := _root_.Http2.Headers.empty,
      messages := messages,
      status := Status.ok
    }

def registerServerStreamingStreamCodec [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedServerStreamingStreamHandler α β) : Registry :=
  registry.registerServerStreamingStreamCodecWithContext name decode encode (fun _ input => handler input)

def registerClientStreamingCodecWithContext [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedClientStreamingContextHandler α β) : Registry :=
  registry.registerClientStreaming name fun request => do
    let inputs ← request.messages.mapM fun message =>
      GrpcM.ofExcept <|
        match decode message with
        | .ok value => .ok value
        | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let output ← handler (RequestContext.ofClientStreamingRequest request) inputs
    let data ← GrpcM.ofExcept <|
      match encode output with
      | .ok value => .ok value
      | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure {
      metadata := _root_.Http2.Headers.empty,
      data := data,
      status := Status.ok
    }

def registerClientStreamingCodec [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedClientStreamingHandler α β) : Registry :=
  registry.registerClientStreamingCodecWithContext name decode encode (fun _ input => handler input)

def registerClientStreamingStreamCodecWithContext [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedClientStreamingStreamContextHandler α β) : Registry :=
  registry.registerClientStreamingStream name fun request => do
    let inputs := request.messages.mapM fun message =>
      GrpcM.ofExcept <|
        match decode message with
        | .ok value => .ok value
        | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let output ← handler (RequestContext.ofClientStreamingStreamRequest request) inputs
    let data ← GrpcM.ofExcept <|
      match encode output with
      | .ok value => .ok value
      | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure {
      metadata := _root_.Http2.Headers.empty,
      data := data,
      status := Status.ok
    }

def registerClientStreamingStreamCodec [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedClientStreamingStreamHandler α β) : Registry :=
  registry.registerClientStreamingStreamCodecWithContext name decode encode (fun _ input => handler input)

def registerBidirectionalStreamingCodecWithContext [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedBidirectionalStreamingContextHandler α β) : Registry :=
  registry.registerBidirectionalStreaming name fun request => do
    let inputs ← request.messages.mapM fun message =>
      GrpcM.ofExcept <|
        match decode message with
        | .ok value => .ok value
        | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let outputs ← handler (RequestContext.ofClientStreamingRequest request) inputs
    let messages ← outputs.mapM fun output =>
      GrpcM.ofExcept <|
        match encode output with
        | .ok value => .ok value
        | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure {
      metadata := _root_.Http2.Headers.empty,
      messages := messages,
      status := Status.ok
    }

def registerBidirectionalStreamingCodec [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedBidirectionalStreamingHandler α β) : Registry :=
  registry.registerBidirectionalStreamingCodecWithContext name decode encode (fun _ input => handler input)

def registerBidirectionalStreamingStreamCodecWithContext [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedBidirectionalStreamingStreamContextHandler α β) : Registry :=
  registry.registerBidirectionalStreamingStream name fun request => do
    let inputs := request.messages.mapM fun message =>
      GrpcM.ofExcept <|
        match decode message with
        | .ok value => .ok value
        | .error err => .error (Status.invalidArgument s!"failed to decode request: {err}")
    let outputs ← handler (RequestContext.ofClientStreamingStreamRequest request) inputs
    let messages := outputs.mapM fun output =>
      GrpcM.ofExcept <|
        match encode output with
        | .ok value => .ok value
        | .error err => .error (Status.internal s!"failed to encode response: {err}")
    pure {
      metadata := _root_.Http2.Headers.empty,
      messages := messages,
      status := Status.ok
    }

def registerBidirectionalStreamingStreamCodec [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray -> Except ε α) (encode : β -> Except ε ByteArray)
    (handler : TypedBidirectionalStreamingStreamHandler α β) : Registry :=
  registry.registerBidirectionalStreamingStreamCodecWithContext name decode encode (fun _ input => handler input)

/-- The first registered entry with the given name, regardless of shape. -/
def findEntry? (registry : Registry) (name : MethodName) : Option MethodEntry :=
  registry.entries.find? (fun entry => entry.name == name)

/-- The first registered handler with the given name and shape. -/
def findHandler? (registry : Registry) (shape : RpcShape) (name : MethodName) :
    Option (Handler shape) :=
  registry.entries.findSome? fun entry =>
    if entry.name == name then entry.handlerFor? shape else none

def findUnary? (registry : Registry) (name : MethodName) : Option UnaryHandler :=
  registry.findHandler? .unary name

def findServerStreaming? (registry : Registry) (name : MethodName) : Option ServerStreamingHandler :=
  registry.findHandler? .serverStreaming name

def findServerStreamingStream? (registry : Registry) (name : MethodName) :
    Option ServerStreamingStreamHandler :=
  registry.findHandler? .serverStreamingStream name

def findClientStreaming? (registry : Registry) (name : MethodName) : Option ClientStreamingHandler :=
  registry.findHandler? .clientStreaming name

def findClientStreamingStream? (registry : Registry) (name : MethodName) :
    Option ClientStreamingStreamHandler :=
  registry.findHandler? .clientStreamingStream name

def findBidirectionalStreaming? (registry : Registry) (name : MethodName) :
    Option BidirectionalStreamingHandler :=
  registry.findHandler? .bidirectionalStreaming name

def findBidirectionalStreamingStream? (registry : Registry) (name : MethodName) :
    Option BidirectionalStreamingStreamHandler :=
  registry.findHandler? .bidirectionalStreamingStream name

private inductive DeadlineResult (α : Type) where
  | completed : Except Status α -> DeadlineResult α
  | expired : DeadlineResult α
  | failed : IO.Error -> DeadlineResult α
  deriving Inhabited

private def deadlineFromNow? : Option Timeout -> IO (Option Nat)
  | none => pure none
  | some timeout => do
      let now ← IO.monoNanosNow
      pure (some (now + timeout.toNanoseconds))

/-- Use the transport's header-time instant when it has one; direct Registry
callers have no header lifecycle, so they start the timeout at decode time. -/
private def deadlineForTimeout (timeout : Option Timeout) (headerDeadline : Option Nat) :
    IO (Option Nat) :=
  match timeout with
  | none => pure none
  | some _ =>
      match headerDeadline with
      | some deadline => pure (some deadline)
      | none => deadlineFromNow? timeout

private def remainingUntilDeadlineMilliseconds (deadlineNanoseconds : Nat) : BaseIO Nat := do
  let now ← IO.monoNanosNow
  if deadlineNanoseconds <= now then
    pure 0
  else
    pure ((deadlineNanoseconds - now + 999999) / 1000000)

private def deadlineExceededAt (deadlineNanoseconds : Nat) : BaseIO Bool := do
  let now ← IO.monoNanosNow
  pure (deadlineNanoseconds <= now)

private def runHandler (action : GrpcM α) : IO (Except Status α) := do
  try
    action.run
  catch err =>
    pure (.error (Status.ofIOError err))

private def finishHandler (result : Except Status α) (cancelOnDeadline : IO Unit) :
    IO (Except Status α) := do
  if let .error status := result then
    if status.code == .deadlineExceeded then cancelOnDeadline
  pure result

/-
`IO.waitAny` blocks a Lean scheduler worker and does not provision a replacement
worker (unlike `Task.get`).  In the old implementation every timed RPC blocked
its dispatch worker while a handler task and an `IO.sleep` task were queued;
enough concurrent calls could therefore occupy the whole pool before any
handler ran.  This race is continuation based: the dispatch task depends on a
winner promise and returns its worker while the handler and libuv timer run.
-/
private def runDeadlinePhaseAsync (deadline? : Option Nat) (action : GrpcM α)
    (runtime? : Option DeadlineRuntime) (discardResult : α → IO Unit)
    (cancelOnDeadline : IO Unit) :
    Std.Async.Async (Except Status α) := do
  match deadline? with
  | none => finishHandler (← runHandler action) cancelOnDeadline
  | some deadline => do
      let externalTimer := runtime?.any (fun runtime => runtime.externalTimer)
      -- A managed scheduler already owns the absolute instant.  Only the
      -- standalone fallback needs a clock read here to size its relative UV
      -- timer; the handler still checks the absolute instant before and after
      -- arbitrary IO in both modes.
      let remainingMilliseconds ←
        if externalTimer then pure 0
        else remainingUntilDeadlineMilliseconds deadline
      if !externalTimer && remainingMilliseconds == 0 then
        cancelOnDeadline
        return .error Deadline.exceededStatus
      let winner ← IO.Promise.new
      -- Standalone calls get one native timer. Managed transports register
      -- the absolute instant with their independent per-connection scheduler,
      -- so allocating and then cancelling another UV timer per RPC is pure
      -- overhead there.
      let stopDeadlineTimer : IO Unit ←
        if externalTimer then
          pure (pure ())
        else do
          -- Arm before starting arbitrary handler IO.  A timer-allocation
          -- failure therefore cannot strand an already-running child.
          let sleeper ← Std.Async.Sleep.mk
            (Std.Time.Millisecond.Offset.ofNat remainingMilliseconds)
          let deadlineTask ← Std.Async.Async.toIO sleeper.wait
          BaseIO.chainTask deadlineTask (sync := true) fun
            | .ok () => winner.resolve (.expired : DeadlineResult α)
            | .error error => winner.resolve (.failed error)
          pure do
            IO.cancel deadlineTask
            try
              sleeper.stop
            catch _ =>
              pure ()
      -- `IO.asTask` is `BaseIO`, so once this binding returns the catch below
      -- always owns an exact task handle; no auxiliary publication Ref is
      -- needed on the hot timed-call path.
      let handlerTask ← IO.asTask do
        if ← deadlineExceededAt deadline then
          winner.resolve (.expired : DeadlineResult α)
          pure ()
        else
          let result ← runHandler action
          if ← deadlineExceededAt deadline then
            winner.resolve (.expired : DeadlineResult α)
          else
            winner.resolve (.completed result)
          -- Only this child can publish .completed. A timer or cancellation
          -- can win even between the clock check and resolve. In that case
          -- this child still owns any acquired stream until it is cancelled.
          if let .ok value := result then
            match winner.result?.get with
            | some (.completed _) => pure ()
            | _ => discardResult value
          pure ()
      -- Managed transports retain this join until after the terminal response.
      let join : Std.Async.Async Unit := do
        try
          discard <| Std.Async.Async.ofAsyncTask handlerTask
        catch _ =>
          pure ()
      try
        -- Resolve at the actual handler completion point.  A callback queued
        -- after the timer would otherwise turn a pre-deadline completion into
        -- a false timeout under scheduler load.
        let unregister ← match runtime? with
          | none => pure (pure ())
          | some runtime =>
              let cancel : IO Unit := do
                winner.resolve (.failed (IO.userError Status.dispatchCancelledMessage))
                IO.cancel handlerTask
              let expire : IO Unit := do
                winner.resolve (.expired : DeadlineResult α)
                IO.cancel handlerTask
              runtime.registerTask deadline cancel expire join
        let selected ← Std.Async.Async.ofAsyncTask
          (Std.Async.AsyncTask.ofPurePromise winner
            (error := "the promise linked to the Async was dropped"))
        -- `Sleep.stop` drops its waiter; cancelling the converted task first
        -- makes that cleanup explicit and keeps no losing timer continuation.
        stopDeadlineTimer
        match selected with
        | .completed result =>
            unregister
            finishHandler result cancelOnDeadline
        | .expired =>
            IO.cancel handlerTask
            -- Task cancellation alone cannot wake a channel receive. Close
            -- its stream before waiting for the standalone child to finish.
            cancelOnDeadline
            if runtime?.isNone then join
            pure (.error Deadline.exceededStatus)
        | .failed error =>
            IO.cancel handlerTask
            if runtime?.isNone then
              cancelOnDeadline
              join
            pure (.error (Status.ofIOError error))
      catch error =>
        winner.resolve (.failed error)
        IO.cancel handlerTask
        cancelOnDeadline
        join
        stopDeadlineTimer
        -- Registration or release can itself fail after the child transferred
        -- ownership to the dispatcher.
        if let some (.completed (.ok value)) := winner.result?.get then
          discardResult value
        pure (.error (Status.ofIOError error))

/-- Run one call phase against an absolute monotonic deadline without parking
a scheduler worker.  Managed transports supply `runtime?` to retain the exact
child across cancellation; callers that install custom authorization use the
same primitive and join its retained child before returning. -/
def runWithDeadlineUntilAsync (deadline? : Option Nat) (action : GrpcM α)
    (runtime? : Option DeadlineRuntime := none) (discardResult : α → IO Unit := fun _ => pure ()) :
    Std.Async.Async (Except Status α) :=
  runDeadlinePhaseAsync deadline? action runtime? discardResult (pure ())

private def runWithDeadlineUntil (deadline? : Option Nat) (action : GrpcM α)
    (discardResult : α → IO Unit := fun _ => pure ()) (cancelOnDeadline : IO Unit := pure ()) :
    GrpcM α :=
  match deadline? with
  | none => ExceptT.mk do finishHandler (← runHandler action) cancelOnDeadline
  | some deadline => ExceptT.mk <|
      Std.Async.Async.block (runDeadlinePhaseAsync (some deadline) action none discardResult
        cancelOnDeadline)

private def checkSendDataSize (registry : Registry) (data : ByteArray) : GrpcM Unit := do
  match registry.maxSendMessageSize with
  | none => pure ()
  | some maxSize =>
      if data.size > maxSize then
        throw (Status.resourceExhausted s!"gRPC response message exceeds configured size limit {maxSize}")
      else
        pure ()

private def validateStatusDetailsTrailer (status : Status) (trailers : _root_.Http2.Headers) : GrpcM Unit := do
  if status.isOk && (trailers.get? "grpc-status-details-bin").isSome then
    throw (Status.internal "grpc-status-details-bin is only valid for non-OK statuses")
  else
    pure ()

private def validateUnaryResponse (registry : Registry) (response : UnaryResponse) :
    GrpcM UnaryResponse := do
  GrpcM.ofExcept (Headers.validateResponseMetadata response.metadata)
  GrpcM.ofExcept (Headers.validateResponseTrailers response.trailers)
  validateStatusDetailsTrailer response.status response.trailers
  if response.status.isOk then
    checkSendDataSize registry response.data
  pure response

private def validateServerStreamingResponse (registry : Registry)
    (response : ServerStreamingResponse) : GrpcM ServerStreamingResponse := do
  GrpcM.ofExcept (Headers.validateResponseMetadata response.metadata)
  GrpcM.ofExcept (Headers.validateResponseTrailers response.trailers)
  validateStatusDetailsTrailer response.status response.trailers
  for message in response.messages do
    checkSendDataSize registry message
  pure response

private def cancelStream (stream : MessageStream α) : IO Unit := do
  try
    discard <| stream.cancel.run
  catch _ =>
    pure ()

private def validateServerStreamingStreamResponse (registry : Registry)
    (response : ServerStreamingStreamResponse) : GrpcM ServerStreamingStreamResponse := do
  try
    GrpcM.ofExcept (Headers.validateResponseMetadata response.metadata)
    GrpcM.ofExcept (Headers.validateResponseTrailers response.trailers)
    validateStatusDetailsTrailer response.status response.trailers
  catch status =>
    cancelStream response.messages
    throw status
  let messages := response.messages.mapM fun message => do
    checkSendDataSize registry message
    pure message
  pure { response with messages := messages }

private def streamResponseOfAggregate (response : ServerStreamingResponse) :
    GrpcM ServerStreamingStreamResponse := do
  let messages ← MessageStream.ofArray response.messages
  pure {
    metadata := response.metadata,
    messages := messages,
    status := response.status,
    trailers := response.trailers
  }

private def collectServerStreamingStreamResponse (response : ServerStreamingStreamResponse) :
    GrpcM ServerStreamingResponse := do
  let messages ← response.messages.collect
  pure {
    metadata := response.metadata,
    messages := messages,
    status := response.status,
    trailers := response.trailers
  }

private def withDeadlineUntil (deadline? : Option Nat) (stream : MessageStream α) :
    MessageStream α :=
  { stream with
    recv? := runWithDeadlineUntil deadline? stream.recv? (cancelOnDeadline := cancelStream stream) }

private def decodeAggregateRequestHeaders (metadata : _root_.Http2.Headers) (bodySize : Nat)
    (headerDeadline : Option Nat)
    (trustedPreflight? : Option Headers.RequestPreflight) :
    GrpcM (MethodName × Option Timeout × Option Nat) := do
  match trustedPreflight? with
    | none => do
        let method ← GrpcM.ofExcept (Headers.validateUnaryRequestHeaders metadata)
        let timeout ← GrpcM.ofExcept (Headers.timeout? metadata)
        GrpcM.ofExcept (Headers.validateContentLength metadata bodySize)
        pure (method, timeout, ← deadlineForTimeout timeout headerDeadline)
    | some preflight => do
        GrpcM.ofExcept (Headers.validateContentLengthValue preflight.contentLength bodySize)
        pure (preflight.method, preflight.timeout, headerDeadline)

private def unaryRequestFromIdentityMessages (metadata : _root_.Http2.Headers)
    (method : MethodName) (timeout : Option Timeout) (deadline? : Option Nat)
    (messages : Array Message) : GrpcM UnaryRequest := do
  if messages.size != 1 then
    throw (Status.invalidArgument s!"unary request expected one message, got {messages.size}")
  let message : Message := messages[0]!
  if message.compressed != CompressionFlag.identity then
    throw (Status.unimplemented "compressed requests are not supported")
  pure {
    method := method,
    metadata := metadata,
    timeout := timeout,
    deadline := deadline?,
    data := message.data
  }

private def decodeUnaryRequest (registry : Registry) (metadata : _root_.Http2.Headers) (body : ByteArray)
    (headerDeadline : Option Nat := none)
    (trustedPreflight? : Option Headers.RequestPreflight := none) :
    GrpcM UnaryRequest := do
  let (method, timeout, deadline?) ←
    decodeAggregateRequestHeaders metadata body.size headerDeadline trustedPreflight?
  let messages : Array Message ←
    GrpcM.ofExcept (Message.decodeAllWithLimit registry.maxReceiveMessageSize body)
  unaryRequestFromIdentityMessages metadata method timeout deadline? messages

/-- Decode a transport aggregate, retaining the first framing pass for identity
messages. HTTP Content-Length always describes the original wire body. -/
private def decodeTransportMessages (registry : Registry) (usesGzip : Bool) (body : ByteArray) :
    GrpcM (Array Message) := do
  match ← GrpcM.ofExcept (Message.prepareBody usesGzip registry.maxReceiveMessageSize body) with
  | .identity messages => pure messages
  | .rewritten normalized =>
      GrpcM.ofExcept (Message.decodeAllWithLimit registry.maxReceiveMessageSize normalized)

private def decodeUnaryTransportBody (registry : Registry) (metadata : _root_.Http2.Headers)
    (usesGzip : Bool) (body : ByteArray)
    (headerDeadline : Option Nat := none)
    (trustedPreflight? : Option Headers.RequestPreflight := none) :
    GrpcM UnaryRequest := do
  let (method, timeout, deadline?) ←
    decodeAggregateRequestHeaders metadata body.size headerDeadline trustedPreflight?
  let messages ← decodeTransportMessages registry usesGzip body
  unaryRequestFromIdentityMessages metadata method timeout deadline? messages

private def decodeClientStreamingRequest (registry : Registry) (metadata : _root_.Http2.Headers)
    (body : ByteArray) (headerDeadline : Option Nat := none)
    (trustedPreflight? : Option Headers.RequestPreflight := none) :
    GrpcM ClientStreamingRequest := do
  let (method, timeout, deadline?) ←
    decodeAggregateRequestHeaders metadata body.size headerDeadline trustedPreflight?
  let messages ← match trustedPreflight? with
    | some preflight => decodeTransportMessages registry preflight.requestUsesGzip body
    | none => GrpcM.ofExcept (Message.decodeAllWithLimit registry.maxReceiveMessageSize body)
  for message in messages do
    if message.compressed != CompressionFlag.identity then
      throw (Status.unimplemented "compressed requests are not supported")
  pure {
    method := method,
    metadata := metadata,
    timeout := timeout,
    deadline := deadline?,
    messages := messages.map (fun message => message.data)
  }

private def decodeClientStreamingStreamRequest (metadata : _root_.Http2.Headers)
    (messages : MessageStream ByteArray) (headerDeadline : Option Nat := none)
    (trustedPreflight? : Option Headers.RequestPreflight := none) :
    GrpcM (ClientStreamingStreamRequest × Option Nat) := do
  let (method, timeout, deadline?) ← match trustedPreflight? with
    | none => do
        let method ← GrpcM.ofExcept (Headers.validateUnaryRequestHeaders metadata)
        let timeout ← GrpcM.ofExcept (Headers.timeout? metadata)
        pure (method, timeout, ← deadlineForTimeout timeout headerDeadline)
    | some preflight =>
        pure (preflight.method, preflight.timeout, headerDeadline)
  pure ({
    method := method,
    metadata := metadata,
    timeout := timeout,
    deadline := deadline?,
    messages := messages
  }, deadline?)

private def clientStreamingRequestOfStream (request : ClientStreamingStreamRequest) :
    GrpcM ClientStreamingRequest := do
  let messages ← request.messages.collect
  pure {
    method := request.method,
    metadata := request.metadata,
    timeout := request.timeout,
    deadline := request.deadline,
    messages := messages
  }

/-- Adapt an aggregate server-streaming handler to the incremental shape. -/
def streamHandlerOfServerStreaming (handler : ServerStreamingHandler) :
    ServerStreamingStreamHandler :=
  fun request => do streamResponseOfAggregate (← handler request)

/-- Adapt an aggregate client-streaming handler to the incremental shape. -/
def streamHandlerOfClientStreaming (handler : ClientStreamingHandler) :
    ClientStreamingStreamHandler :=
  fun request => do handler (← clientStreamingRequestOfStream request)

/-- Adapt an aggregate bidirectional-streaming handler to the incremental
shape. -/
def streamHandlerOfBidirectionalStreaming (handler : BidirectionalStreamingHandler) :
    BidirectionalStreamingStreamHandler :=
  fun request => do
    streamResponseOfAggregate (← handler (← clientStreamingRequestOfStream request))

private structure PreparedDispatch (α : Type) where
  deadline : Option Nat
  action : GrpcM α
  discardResult : α → IO Unit := fun _ => pure ()

private def runPreparedDispatchAsync (prepared : PreparedDispatch α)
    (cancelOnDeadline : IO Unit := pure ()) (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status α) :=
  runDeadlinePhaseAsync prepared.deadline prepared.action runtime? prepared.discardResult
    cancelOnDeadline

private def runPreparedDispatch (prepared : PreparedDispatch α)
    (cancelOnDeadline : IO Unit := pure ()) : GrpcM α :=
  runWithDeadlineUntil prepared.deadline prepared.action prepared.discardResult cancelOnDeadline

private def prepareUnaryRequestDispatch (registry : Registry) (request : UnaryRequest)
    (handler? : Option UnaryHandler) : GrpcM (PreparedDispatch UnaryResponse) := do
  let handler ← match handler? with
    | some handler => pure handler
    | none =>
        match registry.findUnary? request.method with
        | some handler => pure handler
        | none => throw (Status.unimplemented s!"unknown gRPC method {request.method.path}")
  pure {
    deadline := request.deadline,
    action := do
      let response ← handler request
      validateUnaryResponse registry response
  }

private def prepareUnaryDispatch (registry : Registry) (metadata : _root_.Http2.Headers) (body : ByteArray)
    (handler? : Option UnaryHandler) (headerDeadline : Option Nat)
    (trustedPreflight? : Option Headers.RequestPreflight := none) :
    GrpcM (PreparedDispatch UnaryResponse) := do
  let request ← decodeUnaryRequest registry metadata body headerDeadline trustedPreflight?
  prepareUnaryRequestDispatch registry request handler?

private def prepareUnaryTransportBodyDispatch (registry : Registry)
    (metadata : _root_.Http2.Headers) (usesGzip : Bool) (body : ByteArray)
    (handler? : Option UnaryHandler) (headerDeadline : Option Nat)
    (trustedPreflight? : Option Headers.RequestPreflight := none) :
    GrpcM (PreparedDispatch UnaryResponse) := do
  let request ← decodeUnaryTransportBody registry metadata usesGzip body
    headerDeadline trustedPreflight?
  prepareUnaryRequestDispatch registry request handler?

private def prepareServerStreamingStreamDispatch (registry : Registry) (metadata : _root_.Http2.Headers)
    (body : ByteArray) (handler? : Option ServerStreamingStreamHandler)
    (headerDeadline : Option Nat)
    (trustedPreflight? : Option Headers.RequestPreflight := none) :
    GrpcM (PreparedDispatch ServerStreamingStreamResponse) := do
  let request ← match trustedPreflight? with
    | some preflight =>
      decodeUnaryTransportBody registry metadata preflight.requestUsesGzip body
        headerDeadline trustedPreflight?
    | none => decodeUnaryRequest registry metadata body headerDeadline
  let handler ← match handler? with
    | some handler => pure handler
    | none =>
        match registry.findServerStreamingStream? request.method with
        | some handler => pure handler
        | none =>
            match registry.findServerStreaming? request.method with
            | some handler => pure (streamHandlerOfServerStreaming handler)
            | none => throw (Status.unimplemented s!"unknown gRPC method {request.method.path}")
  pure {
    deadline := request.deadline,
    action := do
      let response ← handler request
      validateServerStreamingStreamResponse registry response
    discardResult := fun response => cancelStream response.messages
  }

private def prepareClientStreamingDispatch (registry : Registry) (metadata : _root_.Http2.Headers)
    (messages : MessageStream ByteArray) (handler? : Option ClientStreamingStreamHandler)
    (headerDeadline : Option Nat)
    (trustedPreflight? : Option Headers.RequestPreflight := none) :
    GrpcM (PreparedDispatch UnaryResponse) := do
  let (request, deadline?) ←
    decodeClientStreamingStreamRequest metadata messages headerDeadline trustedPreflight?
  let handler ← match handler? with
    | some handler => pure handler
    | none =>
        match registry.findClientStreamingStream? request.method with
        | some handler => pure handler
        | none =>
            match registry.findClientStreaming? request.method with
            | some handler => pure (streamHandlerOfClientStreaming handler)
            | none => throw (Status.unimplemented s!"unknown gRPC method {request.method.path}")
  pure {
    deadline := deadline?,
    action := do
      let response ← handler request
      validateUnaryResponse registry response
  }

private def prepareBidirectionalStreamingDispatch (registry : Registry) (metadata : _root_.Http2.Headers)
    (messages : MessageStream ByteArray) (handler? : Option BidirectionalStreamingStreamHandler)
    (headerDeadline : Option Nat)
    (trustedPreflight? : Option Headers.RequestPreflight := none) :
    GrpcM (PreparedDispatch ServerStreamingStreamResponse) := do
  let (request, deadline?) ←
    decodeClientStreamingStreamRequest metadata messages headerDeadline trustedPreflight?
  let handler ← match handler? with
    | some handler => pure handler
    | none =>
        match registry.findBidirectionalStreamingStream? request.method with
        | some handler => pure handler
        | none =>
            match registry.findBidirectionalStreaming? request.method with
            | some handler => pure (streamHandlerOfBidirectionalStreaming handler)
            | none => throw (Status.unimplemented s!"unknown gRPC method {request.method.path}")
  pure {
    deadline := deadline?,
    action := do
      let response ← handler request
      validateServerStreamingStreamResponse registry response
    discardResult := fun response => cancelStream response.messages
  }

def dispatchUnary (registry : Registry) (metadata : _root_.Http2.Headers) (body : ByteArray)
    (handler? : Option UnaryHandler := none) (headerDeadline : Option Nat := none) :
    GrpcM UnaryResponse := do
  let prepared ← prepareUnaryDispatch registry metadata body handler? headerDeadline
  runPreparedDispatch prepared

/-- Async-native managed-server dispatch.  The no-deadline branch executes
inline; a timed call owns one cancellable handler task while a managed
transport supplies its shared deadline scheduler. -/
def dispatchUnaryAsync (registry : Registry) (metadata : _root_.Http2.Headers) (body : ByteArray)
    (handler? : Option UnaryHandler := none) (headerDeadline : Option Nat := none)
    (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status UnaryResponse) := do
  match ← runHandler (prepareUnaryDispatch registry metadata body handler? headerDeadline) with
  | .error status => pure (.error status)
  | .ok prepared => runPreparedDispatchAsync prepared (runtime? := runtime?)

/-- Transport unary dispatch with request decompression. The message encoding
is derived from the request metadata, and the raw aggregate is validated
against this registry's receive limit. Successful all-identity requests
transfer the first decoded message array into unary preparation. -/
def dispatchUnaryTransportBodyAsync (registry : Registry) (metadata : _root_.Http2.Headers)
    (body : ByteArray)
    (handler? : Option UnaryHandler := none) (headerDeadline : Option Nat := none)
    (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status UnaryResponse) := do
  match Headers.requestUsesGzip metadata with
  | .error status => pure (.error status)
  | .ok usesGzip =>
      match ← runHandler
          (prepareUnaryTransportBodyDispatch registry metadata usesGzip body handler?
            headerDeadline) with
      | .error status => pure (.error status)
      | .ok prepared => runPreparedDispatchAsync prepared (runtime? := runtime?)

/-- Managed-transport dispatch for a request whose original metadata has
already produced the supplied preflight and authorized handler capability. -/
def dispatchManagedUnaryAsync (registry : Registry) (metadata : _root_.Http2.Headers) (body : ByteArray)
    (preflight : Headers.RequestPreflight) (handler : UnaryHandler)
    (deadline : Option Nat) (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status UnaryResponse) := do
  match ← runHandler
      (prepareUnaryDispatch registry metadata body (some handler) deadline (some preflight)) with
  | .error status => pure (.error status)
  | .ok prepared => runPreparedDispatchAsync prepared (runtime? := runtime?)

/-- Managed-transport counterpart of `dispatchUnaryTransportBodyAsync` using
the retained preflight and authorized handler capability. -/
def dispatchManagedUnaryTransportBodyAsync (registry : Registry)
    (metadata : _root_.Http2.Headers) (body : ByteArray)
    (preflight : Headers.RequestPreflight) (handler : UnaryHandler)
    (deadline : Option Nat) (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status UnaryResponse) := do
  match ← runHandler
      (prepareUnaryTransportBodyDispatch registry metadata
        preflight.requestUsesGzip body (some handler) deadline (some preflight)) with
  | .error status => pure (.error status)
  | .ok prepared => runPreparedDispatchAsync prepared (runtime? := runtime?)

/-- Shared exact-deadline bracket after a unary request has been decoded. -/
private def dispatchManagedUnaryRequestInlineUntilAsync (registry : Registry)
    (request : UnaryRequest) (handler : UnaryHandler) (deadline : Nat)
    (now : BaseIO Nat) : Std.Async.Async (Except Status UnaryResponse) := do
  if deadline <= (← now) then
    pure (.error Deadline.exceededStatus)
  else
    let result ← runHandler do
      let response ← handler request
      validateUnaryResponse registry response
    if deadline <= (← now) then
      pure (.error Deadline.exceededStatus)
    else
      pure result

/-- Run one trusted managed-unary handler inline against a required absolute
monotonic deadline.  `now` is read immediately before and after the arbitrary
handler action, so a handler that starts or finishes at the deadline returns
`DEADLINE_EXCEEDED`.

This is a connection-owner primitive, not a standalone deadline runner.  It
deliberately creates no task, Promise, timer, or scheduler registration.  The
caller must retain and cancel the exact task executing this action, keep the
absolute deadline armed independently, and arbitrate terminal response
publication against expiry, reset, and shutdown. -/
def dispatchManagedUnaryInlineUntilAsync (registry : Registry) (metadata : _root_.Http2.Headers)
    (body : ByteArray) (preflight : Headers.RequestPreflight) (handler : UnaryHandler)
    (deadline : Nat) (now : BaseIO Nat := IO.monoNanosNow) :
    Std.Async.Async (Except Status UnaryResponse) := do
  match ← runHandler
      (decodeUnaryRequest registry metadata body (some deadline) (some preflight)) with
  | .error status =>
      -- Decoding is part of the call phase too.  A malformed or oversized
      -- body that finishes at/after the absolute boundary cannot beat a
      -- scheduler callback merely because that callback has not run yet.
      if deadline <= (← now) then
        pure (.error Deadline.exceededStatus)
      else
        pure (.error status)
  | .ok request =>
      dispatchManagedUnaryRequestInlineUntilAsync registry request handler deadline now

/-- Connection-owner managed unary dispatch from the raw transport aggregate.
Framing, decompression, cached-header, cardinality, and handler errors preserve
the exact deadline precedence and clock brackets of the former two-stage path,
while an identity body is parsed only once. -/
def dispatchManagedUnaryTransportBodyInlineUntilAsync (registry : Registry)
    (metadata : _root_.Http2.Headers) (body : ByteArray)
    (preflight : Headers.RequestPreflight) (handler : UnaryHandler)
    (deadline : Nat) (now : BaseIO Nat := IO.monoNanosNow) :
    Std.Async.Async (Except Status UnaryResponse) := do
  match ← runHandler
      (decodeUnaryTransportBody registry metadata preflight.requestUsesGzip body
        (some deadline) (some preflight)) with
  | .error status =>
      if deadline <= (← now) then
        pure (.error Deadline.exceededStatus)
      else
        pure (.error status)
  | .ok request =>
      dispatchManagedUnaryRequestInlineUntilAsync registry request handler deadline now

def dispatchServerStreamingStream (registry : Registry) (metadata : _root_.Http2.Headers) (body : ByteArray)
    (handler? : Option ServerStreamingStreamHandler := none)
    (headerDeadline : Option Nat := none) :
    GrpcM ServerStreamingStreamResponse := do
  let prepared ←
    prepareServerStreamingStreamDispatch registry metadata body handler? headerDeadline
  let response ← runPreparedDispatch prepared
  pure { response with messages := withDeadlineUntil prepared.deadline response.messages }

/-- Returns the unwrapped stream together with the one absolute deadline.  The
Async HTTP/2 encoder races each receive against that same instant. -/
def dispatchServerStreamingStreamAsync (registry : Registry) (metadata : _root_.Http2.Headers)
    (body : ByteArray) (handler? : Option ServerStreamingStreamHandler := none)
    (headerDeadline : Option Nat := none) (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status (ServerStreamingStreamResponse × Option Nat)) := do
  match ← runHandler <|
      prepareServerStreamingStreamDispatch registry metadata body handler? headerDeadline with
  | .error status => pure (.error status)
  | .ok prepared =>
      match ← runPreparedDispatchAsync prepared (runtime? := runtime?) with
      | .error status => pure (.error status)
      | .ok response => pure (.ok (response, prepared.deadline))

def dispatchManagedServerStreamingStreamAsync (registry : Registry) (metadata : _root_.Http2.Headers)
    (body : ByteArray) (preflight : Headers.RequestPreflight)
    (handler : ServerStreamingStreamHandler) (deadline : Option Nat)
    (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status (ServerStreamingStreamResponse × Option Nat)) := do
  match ← runHandler <|
      prepareServerStreamingStreamDispatch registry metadata body (some handler) deadline
        (some preflight) with
  | .error status => pure (.error status)
  | .ok prepared =>
      match ← runPreparedDispatchAsync prepared (runtime? := runtime?) with
      | .error status => pure (.error status)
      | .ok response => pure (.ok (response, prepared.deadline))

def dispatchServerStreaming (registry : Registry) (metadata : _root_.Http2.Headers) (body : ByteArray)
    (handler? : Option ServerStreamingStreamHandler := none)
    (headerDeadline : Option Nat := none) :
    GrpcM ServerStreamingResponse := do
  let response ← registry.dispatchServerStreamingStream metadata body handler? headerDeadline
  collectServerStreamingStreamResponse response

def dispatchClientStreamingMessageStream (registry : Registry) (metadata : _root_.Http2.Headers)
    (messages : MessageStream ByteArray)
    (handler? : Option ClientStreamingStreamHandler := none)
    (headerDeadline : Option Nat := none) :
    GrpcM UnaryResponse := do
  let prepared ←
    prepareClientStreamingDispatch registry metadata messages handler? headerDeadline
  runPreparedDispatch prepared (cancelStream messages)

def dispatchClientStreamingMessageStreamAsync (registry : Registry) (metadata : _root_.Http2.Headers)
    (messages : MessageStream ByteArray)
    (handler? : Option ClientStreamingStreamHandler := none)
    (headerDeadline : Option Nat := none) (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status UnaryResponse) := do
  match ← runHandler <|
      prepareClientStreamingDispatch registry metadata messages handler? headerDeadline with
  | .error status => pure (.error status)
  | .ok prepared =>
      runPreparedDispatchAsync prepared (cancelStream messages) runtime?

def dispatchManagedClientStreamingMessageStreamAsync (registry : Registry)
    (metadata : _root_.Http2.Headers) (messages : MessageStream ByteArray)
    (preflight : Headers.RequestPreflight) (handler : ClientStreamingStreamHandler)
    (deadline : Option Nat) (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status UnaryResponse) := do
  match ← runHandler <|
      prepareClientStreamingDispatch registry metadata messages (some handler) deadline
        (some preflight) with
  | .error status => pure (.error status)
  | .ok prepared =>
      runPreparedDispatchAsync prepared (cancelStream messages) runtime?

def dispatchClientStreaming (registry : Registry) (metadata : _root_.Http2.Headers) (body : ByteArray)
    (handler? : Option ClientStreamingStreamHandler := none)
    (headerDeadline : Option Nat := none) :
    GrpcM UnaryResponse := do
  let request ← decodeClientStreamingRequest registry metadata body headerDeadline
  let messages ← MessageStream.ofArray request.messages
  registry.dispatchClientStreamingMessageStream metadata messages handler? request.deadline

def dispatchClientStreamingAsync (registry : Registry) (metadata : _root_.Http2.Headers) (body : ByteArray)
    (handler? : Option ClientStreamingStreamHandler := none)
    (headerDeadline : Option Nat := none) (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status UnaryResponse) := do
  match ← runHandler (decodeClientStreamingRequest registry metadata body headerDeadline) with
  | .error status => pure (.error status)
  | .ok request =>
      match ← runHandler (MessageStream.ofArray request.messages) with
      | .error status => pure (.error status)
      | .ok messages =>
          registry.dispatchClientStreamingMessageStreamAsync
            metadata messages handler? request.deadline runtime?

def dispatchManagedClientStreamingAsync (registry : Registry) (metadata : _root_.Http2.Headers)
    (body : ByteArray) (preflight : Headers.RequestPreflight)
    (handler : ClientStreamingStreamHandler) (deadline : Option Nat)
    (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status UnaryResponse) := do
  match ← runHandler
      (decodeClientStreamingRequest registry metadata body deadline (some preflight)) with
  | .error status => pure (.error status)
  | .ok request =>
      match ← runHandler (MessageStream.ofArray request.messages) with
      | .error status => pure (.error status)
      | .ok messages =>
          registry.dispatchManagedClientStreamingMessageStreamAsync
            metadata messages preflight handler deadline runtime?

def dispatchBidirectionalStreamingMessageStream (registry : Registry) (metadata : _root_.Http2.Headers)
    (messages : MessageStream ByteArray)
    (handler? : Option BidirectionalStreamingStreamHandler := none)
    (headerDeadline : Option Nat := none) :
    GrpcM ServerStreamingStreamResponse := do
  let prepared ←
    prepareBidirectionalStreamingDispatch registry metadata messages handler? headerDeadline
  let response ← runPreparedDispatch prepared (cancelStream messages)
  let combinedMessages : MessageStream ByteArray := {
    recv? := response.messages.recv?,
    cancel := do
      response.messages.cancel
      messages.cancel
  }
  let responseMessages := withDeadlineUntil prepared.deadline combinedMessages
  pure {
    response with
    messages := responseMessages
  }

def dispatchBidirectionalStreamingMessageStreamAsync (registry : Registry)
    (metadata : _root_.Http2.Headers) (messages : MessageStream ByteArray)
    (handler? : Option BidirectionalStreamingStreamHandler := none)
    (headerDeadline : Option Nat := none) (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status (ServerStreamingStreamResponse × Option Nat)) := do
  match ← runHandler <|
      prepareBidirectionalStreamingDispatch registry metadata messages handler? headerDeadline with
  | .error status => pure (.error status)
  | .ok prepared =>
      match ← runPreparedDispatchAsync prepared (cancelStream messages) runtime? with
      | .error status => pure (.error status)
      | .ok response =>
          let response := {
            response with
            messages := {
              recv? := response.messages.recv?,
              cancel := do
                response.messages.cancel
                messages.cancel
            }
          }
          pure (.ok (response, prepared.deadline))

def dispatchManagedBidirectionalStreamingMessageStreamAsync (registry : Registry)
    (metadata : _root_.Http2.Headers) (messages : MessageStream ByteArray)
    (preflight : Headers.RequestPreflight) (handler : BidirectionalStreamingStreamHandler)
    (deadline : Option Nat) (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status (ServerStreamingStreamResponse × Option Nat)) := do
  match ← runHandler <|
      prepareBidirectionalStreamingDispatch registry metadata messages (some handler) deadline
        (some preflight) with
  | .error status => pure (.error status)
  | .ok prepared =>
      match ← runPreparedDispatchAsync prepared (cancelStream messages) runtime? with
      | .error status => pure (.error status)
      | .ok response =>
          let response := {
            response with
            messages := {
              recv? := response.messages.recv?,
              cancel := do
                response.messages.cancel
                messages.cancel
            }
          }
          pure (.ok (response, prepared.deadline))

def dispatchBidirectionalStreamingStream (registry : Registry) (metadata : _root_.Http2.Headers)
    (body : ByteArray) (handler? : Option BidirectionalStreamingStreamHandler := none)
    (headerDeadline : Option Nat := none) :
    GrpcM ServerStreamingStreamResponse := do
  let request ← decodeClientStreamingRequest registry metadata body headerDeadline
  let messages ← MessageStream.ofArray request.messages
  registry.dispatchBidirectionalStreamingMessageStream
    metadata messages handler? request.deadline

def dispatchBidirectionalStreamingStreamAsync (registry : Registry) (metadata : _root_.Http2.Headers)
    (body : ByteArray) (handler? : Option BidirectionalStreamingStreamHandler := none)
    (headerDeadline : Option Nat := none) (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status (ServerStreamingStreamResponse × Option Nat)) := do
  match ← runHandler (decodeClientStreamingRequest registry metadata body headerDeadline) with
  | .error status => pure (.error status)
  | .ok request =>
      match ← runHandler (MessageStream.ofArray request.messages) with
      | .error status => pure (.error status)
      | .ok messages =>
          registry.dispatchBidirectionalStreamingMessageStreamAsync
            metadata messages handler? request.deadline runtime?

def dispatchManagedBidirectionalStreamingStreamAsync (registry : Registry)
    (metadata : _root_.Http2.Headers) (body : ByteArray) (preflight : Headers.RequestPreflight)
    (handler : BidirectionalStreamingStreamHandler) (deadline : Option Nat)
    (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status (ServerStreamingStreamResponse × Option Nat)) := do
  match ← runHandler
      (decodeClientStreamingRequest registry metadata body deadline (some preflight)) with
  | .error status => pure (.error status)
  | .ok request =>
      match ← runHandler (MessageStream.ofArray request.messages) with
      | .error status => pure (.error status)
      | .ok messages =>
          registry.dispatchManagedBidirectionalStreamingMessageStreamAsync
            metadata messages preflight handler deadline runtime?

def dispatchBidirectionalStreaming (registry : Registry) (metadata : _root_.Http2.Headers) (body : ByteArray)
    (handler? : Option BidirectionalStreamingStreamHandler := none)
    (headerDeadline : Option Nat := none) :
    GrpcM ServerStreamingResponse := do
  let response ←
    registry.dispatchBidirectionalStreamingStream metadata body handler? headerDeadline
  collectServerStreamingStreamResponse response

/-- Managed owners publish the terminal response before stream cleanup.
Standalone receives cancel the stream and join the child before returning. -/
def recvWithDeadlineUntilAsync (deadline? : Option Nat) (stream : MessageStream α)
    (runtime? : Option DeadlineRuntime := none) :
    Std.Async.Async (Except Status (Option α)) :=
  runDeadlinePhaseAsync deadline? stream.recv? runtime? (fun _ => pure ())
    (if runtime?.isNone then cancelStream stream else pure ())

/-! ## Registry well-formedness -/

/-- The registered method names, in registration order. -/
def names (registry : Registry) : List MethodName :=
  registry.entries.toList.map MethodEntry.name

/-- A registry is well formed when no method name is registered twice, so
name lookup identifies a unique entry. -/
def WellFormed (registry : Registry) : Prop :=
  registry.names.Nodup

theorem empty_wellFormed : Registry.empty.WellFormed := by
  simp [WellFormed, names, empty]

/-- `registerChecked` succeeds exactly when the name is not yet registered. -/
theorem registerChecked_ok_elim {registry registry' : Registry} {entry : MethodEntry}
    (h : registry.registerChecked entry = .ok registry') :
    registry'.entries = registry.entries.push entry
      ∧ registry.findEntry? entry.name = none := by
  unfold registerChecked at h
  split at h
  next => cases h
  next hnone => cases h; exact ⟨rfl, hnone⟩


private theorem findEntry?_toList {registry : Registry} {name : MethodName} :
    registry.findEntry? name
      = registry.entries.toList.find? (fun entry => entry.name == name) := by
  simp [findEntry?, Array.find?_toList]

/-- Checked registration preserves well-formedness. -/
theorem registerChecked_wellFormed {registry registry' : Registry} {entry : MethodEntry}
    (hwf : registry.WellFormed) (h : registry.registerChecked entry = .ok registry') :
    registry'.WellFormed := by
  obtain ⟨hentries, hnone⟩ := registerChecked_ok_elim h
  rw [findEntry?_toList, List.find?_eq_none] at hnone
  simp only [WellFormed, names, hentries, Array.toList_push, List.map_append,
    List.map_cons, List.map_nil, List.nodup_append] at *
  refine ⟨hwf, by simp, ?_⟩
  intro a ha b hb
  simp only [List.mem_singleton] at hb
  subst hb
  simp only [List.mem_map] at ha
  obtain ⟨existing, hmem, hname⟩ := ha
  have := hnone existing hmem
  simp only [beq_iff_eq] at this
  exact hname ▸ this

private theorem mapEntries_names {registry : Registry} {f : MethodEntry -> MethodEntry}
    (hf : ∀ entry, (f entry).name = entry.name) :
    (registry.mapEntries f).names = registry.names := by
  simp only [names, mapEntries, Array.toList_map, List.map_map, Function.comp_def]
  exact List.map_congr_left fun entry _ => hf entry

/-- Mapping entries with a name-preserving `f` preserves well-formedness. -/
theorem mapEntries_wellFormed {registry : Registry} {f : MethodEntry -> MethodEntry}
    (hf : ∀ entry, (f entry).name = entry.name) (hwf : registry.WellFormed) :
    (registry.mapEntries f).WellFormed := by
  unfold WellFormed at hwf ⊢
  rw [mapEntries_names hf]
  exact hwf

/-- After successful checked registration, looking up the new name finds the
new entry. -/
theorem registerChecked_findEntry_self {registry registry' : Registry} {entry : MethodEntry}
    (h : registry.registerChecked entry = .ok registry') :
    registry'.findEntry? entry.name = some entry := by
  obtain ⟨hentries, hnone⟩ := registerChecked_ok_elim h
  rw [findEntry?_toList] at hnone ⊢
  rw [hentries, Array.toList_push, List.find?_append, hnone]
  simp

/-- Checked registration does not change lookups of other names. -/
theorem registerChecked_findEntry_other {registry registry' : Registry} {entry : MethodEntry}
    {name : MethodName} (h : registry.registerChecked entry = .ok registry')
    (hne : name ≠ entry.name) :
    registry'.findEntry? name = registry.findEntry? name := by
  obtain ⟨hentries, -⟩ := registerChecked_ok_elim h
  rw [findEntry?_toList, findEntry?_toList (registry := registry)]
  rw [hentries, Array.toList_push, List.find?_append]
  have hne' : (entry.name == name) = false := by
    simp [beq_eq_false_iff_ne, Ne.symm hne]
  have : [entry].find? (fun e => e.name == name) = none := by
    simp [List.find?, hne']
  rw [this, Option.or_none]

private theorem nodup_names_unique {l : List MethodEntry}
    (h : (l.map MethodEntry.name).Nodup) :
    ∀ e₁ ∈ l, ∀ e₂ ∈ l, e₁.name = e₂.name → e₁ = e₂ := by
  induction l with
  | nil => intro e₁ h₁; cases h₁
  | cons head tail ih =>
      simp only [List.map_cons, List.nodup_cons] at h
      obtain ⟨hhead, htail⟩ := h
      intro e₁ h₁ e₂ h₂ hname
      cases h₁ with
      | head =>
          cases h₂ with
          | head => rfl
          | tail _ h₂ =>
              exact absurd (List.mem_map.mpr ⟨e₂, h₂, hname.symm⟩) hhead
      | tail _ h₁ =>
          cases h₂ with
          | head =>
              exact absurd (List.mem_map.mpr ⟨e₁, h₁, hname⟩) hhead
          | tail _ h₂ => exact ih htail e₁ h₁ e₂ h₂ hname

/-- In a well-formed registry an entry is uniquely determined by its name. -/
theorem wellFormed_entry_unique {registry : Registry} {e₁ e₂ : MethodEntry}
    (hwf : registry.WellFormed) (h₁ : e₁ ∈ registry.entries)
    (h₂ : e₂ ∈ registry.entries) (hname : e₁.name = e₂.name) : e₁ = e₂ :=
  nodup_names_unique hwf e₁ (Array.mem_def.mp h₁) e₂ (Array.mem_def.mp h₂) hname

/-- In a well-formed registry, lookup of a registered entry's name finds
exactly that entry. -/
theorem wellFormed_findEntry_of_mem {registry : Registry} {entry : MethodEntry}
    (hwf : registry.WellFormed) (hmem : entry ∈ registry.entries) :
    registry.findEntry? entry.name = some entry := by
  rw [findEntry?_toList]
  have hmem' := Array.mem_def.mp hmem
  have hfound : ∃ found, registry.entries.toList.find?
      (fun e => e.name == entry.name) = some found := by
    match hf : registry.entries.toList.find? (fun e => e.name == entry.name) with
    | some found => exact ⟨found, hf⟩
    | none =>
        rw [List.find?_eq_none] at hf
        exact absurd (by simp : (entry.name == entry.name) = true) (hf entry hmem')
  obtain ⟨found, hf⟩ := hfound
  have hfmem : found ∈ registry.entries.toList := List.mem_of_find?_eq_some hf
  have hfname : found.name = entry.name := by
    have := List.find?_some hf
    simpa using this
  rw [hf]
  exact congrArg some (nodup_names_unique hwf found hfmem entry hmem' hfname)

end Registry

/--
View of a method entry as the dispatch family it belongs to, with the handler
carried at the family's incremental shape.  This is the single place where an
entry's shape is matched, so every dispatch path receives a handler whose
type already agrees with the wire protocol it drives.
-/
inductive DispatchHandler where
  | unary (handler : UnaryHandler)
  | serverStreaming (handler : ServerStreamingStreamHandler)
  | clientStreaming (handler : ClientStreamingStreamHandler)
  | bidirectionalStreaming (handler : BidirectionalStreamingStreamHandler)

/-- Classify an entry into its dispatch family, adapting aggregate handlers
to the family's incremental shape. -/
def MethodEntry.dispatchHandler (entry : MethodEntry) : DispatchHandler :=
  match entry with
  | { shape := .unary, handler, .. } => .unary handler
  | { shape := .serverStreaming, handler, .. } =>
      .serverStreaming (Registry.streamHandlerOfServerStreaming handler)
  | { shape := .serverStreamingStream, handler, .. } => .serverStreaming handler
  | { shape := .clientStreaming, handler, .. } =>
      .clientStreaming (Registry.streamHandlerOfClientStreaming handler)
  | { shape := .clientStreamingStream, handler, .. } => .clientStreaming handler
  | { shape := .bidirectionalStreaming, handler, .. } =>
      .bidirectionalStreaming (Registry.streamHandlerOfBidirectionalStreaming handler)
  | { shape := .bidirectionalStreamingStream, handler, .. } =>
      .bidirectionalStreaming handler

end Grpc
