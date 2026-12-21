module

public import Grpc.Protocol
public import Grpc.Execution
import Std.Async.Timer

public section

namespace Grpc

open Std.Async

abbrev UnaryHandler := UnaryRequest → GrpcM UnaryResponse
abbrev ServerStreamingHandler := UnaryRequest → GrpcM ServerStreamingResponse
abbrev ClientStreamingHandler := ClientStreamingRequest → GrpcM UnaryResponse
abbrev BidirectionalStreamingHandler := ClientStreamingRequest → GrpcM ServerStreamingResponse

abbrev TypedUnaryHandler (α β : Type) := RequestContext → α → GrpcM β
abbrev TypedServerStreamingHandler (α β : Type) := RequestContext → α → GrpcM (MessageStream β)
abbrev TypedClientStreamingHandler (α β : Type) := RequestContext → MessageStream α → GrpcM β
abbrev TypedBidirectionalStreamingHandler (α β : Type) :=
  RequestContext → MessageStream α → GrpcM (MessageStream β)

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
  | pure (authenticate : RequestContext -> Except Status α)
  | effectful (authenticate : RequestContext -> GrpcM α)

/-- The four wire shapes. Every streaming direction is incremental. -/
inductive RpcShape where
  | unary
  | serverStreaming
  | clientStreaming
  | bidirectionalStreaming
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
  | .clientStreaming => ClientStreamingHandler
  | .bidirectionalStreaming => BidirectionalStreamingHandler

/-- Method-local resolution of the handler selected at `END_HEADERS`.  An
authenticated registration uses this resolver to capture its authenticated
principal in the exact handler that later receives request DATA. -/
inductive RequestHeaderHandlerResolver (shape : RpcShape) where
  | registered
  | pure (resolve : RequestContext -> Except Status (Handler shape))
  | effectful (resolve : RequestContext -> GrpcM (Handler shape))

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
  uses the registered handler. -/
  requestHeaderHandlerResolver :
    RequestHeaderHandlerResolver shape := .registered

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
ensures dispatch uses the exact object that was authorized before any request
message was decoded. Because the result is indexed by the entry, an accepted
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

/-- A bounded, nonblocking policy that runs inline at END_HEADERS. -/
abbrev PureRequestHeaderAuthorizer :=
  (entry : MethodEntry) → RequestContext → AuthorizationResult entry

/-- An effectful policy sharing the call's deadline and cancellation signal. -/
abbrev RequestHeaderAuthorizer :=
  (entry : MethodEntry) → RequestContext → GrpcM (AuthorizationResult entry)

private inductive HeaderPolicy where
  | pure (authorize : PureRequestHeaderAuthorizer)
  | effectful (authorize : RequestHeaderAuthorizer)

/-- A shape-preserving interceptor applied to the effective handler after
method-local resolution and registry-global request authorization. -/
abbrev HandlerInterceptor :=
  (entry : MethodEntry) -> Handler entry.shape -> Handler entry.shape

/-- Registration rejected because the method name is already registered. -/
structure DuplicateMethod where
  name : MethodName
  deriving Repr, DecidableEq

instance : ToString DuplicateMethod where
  toString duplicate := s!"duplicate gRPC method {duplicate.name.path}"

structure Registry where
  maxReceiveMessageSize : Option Nat := some Message.defaultMaxDecompressedSize
  maxSendMessageSize : Option Nat := some Message.defaultMaxDecompressedSize
  /-- Whether responses may use gzip when the peer advertises it. Request
  decompression remains available independently. -/
  enableResponseCompression : Bool := true
  private policy : HeaderPolicy := .pure fun entry _ => .accept entry.handler
  private handlerInterceptors : Array HandlerInterceptor := #[]
  private methods : Array MethodEntry := #[]

namespace Registry

/-- Registered methods in declaration order. -/
def entries (registry : Registry) := registry.methods

def empty : Registry := {}

def withMaxReceiveMessageSize (registry : Registry) (size : Nat) : Registry :=
  { registry with maxReceiveMessageSize := some size }

def withMaxSendMessageSize (registry : Registry) (size : Nat) : Registry :=
  { registry with maxSendMessageSize := some size }

/-- Enable or disable negotiated response compression for every registered
method. Disabling it does not change accepted request encodings. -/
def withResponseCompression (registry : Registry) (enabled : Bool) : Registry :=
  { registry with enableResponseCompression := enabled }

/-- Replace any previous global policy, including a bounded pure policy. -/
def withRequestHeaderAuthorizer (registry : Registry)
    (authorizer : RequestHeaderAuthorizer) : Registry :=
  { registry with policy := .effectful authorizer }

/-- Replace any previous global policy with a bounded pure policy. -/
def withPureRequestHeaderAuthorizer (registry : Registry)
    (authorizer : PureRequestHeaderAuthorizer) : Registry :=
  { registry with policy := .pure authorizer }

/-- Wrap the selected handler after local and global authorization. -/
def withHandlerInterceptor (registry : Registry)
    (interceptor : HandlerInterceptor) : Registry :=
  { registry with handlerInterceptors := registry.handlerInterceptors.push interceptor }

def usesEffectfulRequestHeaderResolution (registry : Registry) (entry : MethodEntry) : Bool :=
  match registry.policy with
  | .effectful _ => true
  | .pure _ => entry.requestHeaderHandlerResolver.isEffectful

/-- Apply the registered shape-preserving wrappers to an accepted handler. -/
def interceptHandler (registry : Registry) (entry : MethodEntry)
    (handler : Handler entry.shape) : Handler entry.shape :=
  registry.handlerInterceptors.foldl (fun handler interceptor =>
    interceptor entry handler) handler

namespace Authorization

inductive Command (entry : MethodEntry) where
  | resolve (request : RequestContext)
  | authorize (request : RequestContext) (resolved : Handler entry.shape)

@[expose] def Command.Return (entry : MethodEntry) : Command entry → Type
  | .resolve _ => Handler entry.shape
  | .authorize _ _ => AuthorizationResult entry

@[expose] def Outcome {entry : MethodEntry} (command : Command entry) :=
  Except Status (command.Return entry)

/-- This finite program is the managed header-authorization implementation.
Both bounded-pure and effectful callbacks use the same ordered decisions. -/
def program (registry : Registry) (entry : MethodEntry) (request : RequestContext) :
    Execution.Program (Command entry) Outcome (Except Status (AuthorizationResult entry)) :=
  .call (.resolve request) fun
    | .error status => .done (.error status)
    | .ok resolved => .call (.authorize request resolved) fun
        | .error status => .done (.error status)
        | .ok (.reject status) => .done (.ok (.reject status))
        | .ok (.accept selected) =>
            .done (.ok (.accept (registry.interceptHandler entry selected)))

/-- Acceptance requires a successful actual resolver result followed by the
global authorizer's acceptance of that resolved handler. Interceptors wrap
exactly the accepted handler, and do not authorize a rejected request. -/
theorem acceptance_trace {registry : Registry} {entry : MethodEntry}
    {request : RequestContext}
    {trace : List (Execution.Event (Command entry) Outcome)}
    {handler : Handler entry.shape}
    (executed : Execution.Executes (program registry entry request) trace (.ok (.accept handler))) :
    ∃ resolved selected, handler = interceptHandler registry entry selected ∧
      trace = [⟨.resolve request, .ok resolved⟩,
        ⟨.authorize request resolved, .ok (.accept selected)⟩] := by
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
    (request : RequestContext) :=
  { decision : AuthorizationResult entry // ∃ trace,
    Execution.Executes (program registry entry request) trace (.ok decision) }

/-- An accepted handler with its exact request-header decision evidence. -/
structure Acceptance (registry : Registry) (entry : MethodEntry)
    (request : RequestContext) where
  handler : Handler entry.shape
  accepted : ∃ trace, Execution.Executes (program registry entry request)
    trace (.ok (.accept handler))

@[expose] def Acceptance.selectedEntry (acceptance : Acceptance registry entry request) : MethodEntry :=
  { entry with handler := acceptance.handler, requestHeaderHandlerResolver := .registered }

private def invoke [Monad m] (run : ∀ {α : Type}, GrpcM α → m (Except Status α))
    (registry : Registry) (entry : MethodEntry) (command : Command entry) : m (Outcome command) :=
  match command with
  | .resolve request =>
      match entry.requestHeaderHandlerResolver with
      | .registered => pure (.ok entry.handler)
      | .pure resolve => pure (resolve request)
      | .effectful resolve => run (resolve request)
  | .authorize request resolved => do
      let selected := { entry with handler := resolved, requestHeaderHandlerResolver := .registered }
      let result ← match registry.policy with
        | .pure authorize => pure (.ok (authorize selected request))
        | .effectful authorize => run (authorize selected request)
      match result with
      | .error status => pure (.error status)
      | .ok (.reject status) => pure (.ok (.reject status))
      | .ok (.accept handler) => pure (.ok (.accept handler))

private def interpret [Monad m] (run : ∀ {α : Type}, GrpcM α → m (Except Status α))
    (registry : Registry) (entry : MethodEntry) (request : RequestContext) :
    m (Except Status (Decision registry entry request)) := do
  let completion ← (program registry entry request).interpret (invoke run registry entry)
  match completion with
  | ⟨.error status, _⟩ => pure (.error status)
  | ⟨.ok decision, evidence⟩ => pure (.ok ⟨decision, evidence⟩)

end Authorization

/-- Use the identical command program and proof for registered and pure
methods. The Id interpreter cannot execute effectful code. -/
def authorizePure? (registry : Registry) (entry : MethodEntry) (request : RequestContext) :
    Option (Except Status (Authorization.Decision registry entry request)) :=
  if registry.usesEffectfulRequestHeaderResolution entry then none
  else some (Authorization.interpret (m := Id)
    (fun _ => .error (Status.internal "effectful policy in pure authorization"))
    registry entry request)

def authorizeRequestHeadersCertified (registry : Registry) (entry : MethodEntry)
    (request : RequestContext) : GrpcM (Authorization.Decision registry entry request) :=
  match registry.authorizePure? entry request with
  | some result => GrpcM.ofExcept result
  | none =>
      -- A local lookup can finish after a reset. Check each effect so a
      -- late result cannot start another lookup or select a handler.
      ExceptT.mk <| Authorization.interpret (fun action => GrpcM.runCatching do
        request.checkActive
        let value ← action
        request.checkActive
        return value) registry entry request

def authorizeRequestHeaders (registry : Registry) (entry : MethodEntry)
    (request : RequestContext) : GrpcM (AuthorizationResult entry) := do
  pure (← registry.authorizeRequestHeadersCertified entry request).val

/-- Registration that rejects duplicate method names instead of appending a
shadowed entry.  `Registry.WellFormed` is preserved by construction. -/
def registerChecked (registry : Registry) (entry : MethodEntry) :
    Except DuplicateMethod Registry :=
  match registry.entries.find? (fun existing => existing.name == entry.name) with
  | some _ => .error { name := entry.name }
  | none => .ok { registry with methods := registry.entries.push entry }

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

def registerUnary (registry : Registry) (name : MethodName)
    (handler : UnaryHandler) : Except DuplicateMethod Registry :=
  registry.registerChecked { name, shape := .unary, handler }

def registerServerStreaming (registry : Registry) (name : MethodName)
    (handler : ServerStreamingHandler) : Except DuplicateMethod Registry :=
  registry.registerChecked { name, shape := .serverStreaming, handler }

def registerClientStreaming (registry : Registry) (name : MethodName)
    (handler : ClientStreamingHandler) : Except DuplicateMethod Registry :=
  registry.registerChecked { name, shape := .clientStreaming, handler }

def registerBidirectionalStreaming (registry : Registry) (name : MethodName)
    (handler : BidirectionalStreamingHandler) : Except DuplicateMethod Registry :=
  registry.registerChecked { name, shape := .bidirectionalStreaming, handler }

private def unauthenticatedHandler : (shape : RpcShape) -> Handler shape
  | .unary => fun _ =>
      throw (Status.error .unauthenticated
        "authenticated method was dispatched without resolving request headers")
  | .serverStreaming => fun _ =>
      throw (Status.error .unauthenticated
        "authenticated method was dispatched without resolving request headers")
  | .clientStreaming => fun _ =>
      throw (Status.error .unauthenticated
        "authenticated method was dispatched without resolving request headers")
  | .bidirectionalStreaming => fun _ =>
      throw (Status.error .unauthenticated
        "authenticated method was dispatched without resolving request headers")

private def authenticatedHandlerResolver (authenticator : RequestAuthenticator principal)
    (handler : Authenticated principal -> Handler shape) :
    RequestHeaderHandlerResolver shape :=
  match authenticator with
  | .pure authenticate => .pure fun request =>
      (authenticate request).map fun principal => handler ⟨principal⟩
  | .effectful authenticate => .effectful fun request => do
      let principal ← authenticate request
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
only after its request authenticates successfully. The registered
raw handler is deliberately fail-closed. -/
def registerAuthenticated (registry : Registry) (name : MethodName) (shape : RpcShape)
    (authenticator : RequestAuthenticator principal)
    (handler : Authenticated principal -> Handler shape) : Except DuplicateMethod Registry :=
  registry.registerChecked (authenticatedMethodEntry name shape authenticator handler)

private def decodeInput [ToString ε] (decode : ByteArray → Except ε α)
    (data : ByteArray) : GrpcM α :=
  GrpcM.ofExcept <| (decode data).mapError fun err =>
    Status.invalidArgument s!"failed to decode request: {err}"

private def encodeOutput [ToString ε] (encode : β → Except ε ByteArray)
    (output : β) : GrpcM ByteArray :=
  GrpcM.ofExcept <| (encode output).mapError fun err =>
    Status.internal s!"failed to encode response: {err}"

private def unaryCodec [ToString ε]
    (decode : ByteArray → Except ε α) (encode : β → Except ε ByteArray)
    (handler : TypedUnaryHandler α β) : UnaryHandler := fun request => do
  let input ← decodeInput decode request.data
  let output ← handler request.toRequestContext input
  pure { data := ← encodeOutput encode output }

def registerUnaryCodec [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray → Except ε α) (encode : β → Except ε ByteArray)
    (handler : TypedUnaryHandler α β) : Except DuplicateMethod Registry :=
  registry.registerUnary name (unaryCodec decode encode handler)

def registerAuthenticatedUnaryCodec [ToString ε]
    (registry : Registry) (name : MethodName) (authenticator : RequestAuthenticator principal)
    (decode : ByteArray → Except ε α) (encode : β → Except ε ByteArray)
    (handler : RequestContext → Authenticated principal → α → GrpcM β) :
    Except DuplicateMethod Registry :=
  registry.registerAuthenticated name .unary authenticator fun principal =>
    unaryCodec decode encode fun ctx => handler ctx principal

private def serverStreamingCodec [ToString ε]
    (decode : ByteArray → Except ε α) (encode : β → Except ε ByteArray)
    (handler : TypedServerStreamingHandler α β) : ServerStreamingHandler := fun request => do
  let input ← decodeInput decode request.data
  let output ← handler request.toRequestContext input
  pure { messages := output.mapM (encodeOutput encode) }

def registerServerStreamingCodec [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray → Except ε α) (encode : β → Except ε ByteArray)
    (handler : TypedServerStreamingHandler α β) : Except DuplicateMethod Registry :=
  registry.registerServerStreaming name (serverStreamingCodec decode encode handler)

def registerAuthenticatedServerStreamingCodec [ToString ε]
    (registry : Registry) (name : MethodName) (authenticator : RequestAuthenticator principal)
    (decode : ByteArray → Except ε α) (encode : β → Except ε ByteArray)
    (handler : RequestContext → Authenticated principal → α → GrpcM (MessageStream β)) :
    Except DuplicateMethod Registry :=
  registry.registerAuthenticated name .serverStreaming authenticator fun principal =>
    serverStreamingCodec decode encode fun ctx => handler ctx principal

private def clientStreamingCodec [ToString ε]
    (decode : ByteArray → Except ε α) (encode : β → Except ε ByteArray)
    (handler : TypedClientStreamingHandler α β) : ClientStreamingHandler := fun request => do
  let input := request.messages.mapM (decodeInput decode)
  let output ← handler request.toRequestContext input
  pure { data := ← encodeOutput encode output }

def registerClientStreamingCodec [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray → Except ε α) (encode : β → Except ε ByteArray)
    (handler : TypedClientStreamingHandler α β) : Except DuplicateMethod Registry :=
  registry.registerClientStreaming name (clientStreamingCodec decode encode handler)

def registerAuthenticatedClientStreamingCodec [ToString ε]
    (registry : Registry) (name : MethodName) (authenticator : RequestAuthenticator principal)
    (decode : ByteArray → Except ε α) (encode : β → Except ε ByteArray)
    (handler : RequestContext → Authenticated principal → MessageStream α → GrpcM β) :
    Except DuplicateMethod Registry :=
  registry.registerAuthenticated name .clientStreaming authenticator fun principal =>
    clientStreamingCodec decode encode fun ctx => handler ctx principal

private def bidirectionalStreamingCodec [ToString ε]
    (decode : ByteArray → Except ε α) (encode : β → Except ε ByteArray)
    (handler : TypedBidirectionalStreamingHandler α β) : BidirectionalStreamingHandler := fun request => do
  let input := request.messages.mapM (decodeInput decode)
  let output ← handler request.toRequestContext input
  pure { messages := output.mapM (encodeOutput encode) }

def registerBidirectionalStreamingCodec [ToString ε] (registry : Registry) (name : MethodName)
    (decode : ByteArray → Except ε α) (encode : β → Except ε ByteArray)
    (handler : TypedBidirectionalStreamingHandler α β) : Except DuplicateMethod Registry :=
  registry.registerBidirectionalStreaming name (bidirectionalStreamingCodec decode encode handler)

def registerAuthenticatedBidirectionalStreamingCodec [ToString ε]
    (registry : Registry) (name : MethodName) (authenticator : RequestAuthenticator principal)
    (decode : ByteArray → Except ε α) (encode : β → Except ε ByteArray)
    (handler : RequestContext → Authenticated principal → MessageStream α → GrpcM (MessageStream β)) :
    Except DuplicateMethod Registry :=
  registry.registerAuthenticated name .bidirectionalStreaming authenticator fun principal =>
    bidirectionalStreamingCodec decode encode fun ctx => handler ctx principal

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

def findClientStreaming? (registry : Registry) (name : MethodName) : Option ClientStreamingHandler :=
  registry.findHandler? .clientStreaming name

def findBidirectionalStreaming? (registry : Registry) (name : MethodName) :
    Option BidirectionalStreamingHandler :=
  registry.findHandler? .bidirectionalStreaming name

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

private def cancelStream (stream : MessageStream α) : Async Unit := do
  discard <| stream.cancel.runCatching

private def validateServerStreamingResponse (registry : Registry)
    (response : ServerStreamingResponse) : GrpcM ServerStreamingResponse := do
  try
    GrpcM.ofExcept (Headers.validateResponseMetadata response.metadata)
    GrpcM.ofExcept (Headers.validateResponseTrailers response.trailers)
    validateStatusDetailsTrailer response.status response.trailers
  catch status =>
    GrpcM.ofAsync (cancelStream response.messages)
    throw status
  let messages := response.messages.mapM fun message => do
    checkSendDataSize registry message
    pure message
  pure { response with messages := messages }

/-- Decode a transport aggregate, retaining the first framing pass for identity
messages. HTTP Content-Length always describes the original wire body. -/
private def decodeTransportMessages (registry : Registry) (usesGzip : Bool) (body : ByteArray) :
    GrpcM (Array Message) := do
  match ← GrpcM.ofExcept (Message.prepareBody usesGzip registry.maxReceiveMessageSize body) with
  | .identity messages => pure messages
  | .rewritten normalized =>
      GrpcM.ofExcept (Message.decodeAllWithLimit registry.maxReceiveMessageSize normalized)


/-- A transport has either one wire body or a flow-controlled stream of
decoded messages. Only unary and server streaming consume the former. -/
inductive Input where
  | body (bytes : ByteArray)
  | stream (messages : MessageStream ByteArray)

inductive Response where
  | unary (response : UnaryResponse)
  | streaming (response : ServerStreamingResponse)

def Response.cancel : Response → Async Unit
  | .unary _ => pure ()
  | .streaming response => cancelStream response.messages

private def decodeUnary (registry : Registry) (context : RequestContext)
    (preflight : Headers.RequestPreflight) (body : ByteArray) : GrpcM UnaryRequest := do
  GrpcM.ofExcept (Headers.validateContentLengthValue preflight.contentLength body.size)
  let messages ← decodeTransportMessages registry preflight.requestUsesGzip body
  if messages.size != 1 then
    throw (Status.invalidArgument s!"unary request expected one message, got {messages.size}")
  let message := messages[0]!
  if message.compressed != CompressionFlag.identity then
    throw (Status.unimplemented "compressed requests are not supported")
  pure { toRequestContext := context, data := message.data }

/-- Check absolute time immediately before and after application code, even
when it failed. The connection separately arbitrates output publication. -/
def clockBracket (deadline : Option MonoInstantNs) (action : GrpcM α)
    (discardResult : α → Async Unit := fun _ => pure ())
    (now : BaseIO MonoInstantNs := MonoInstantNs.now) : GrpcM α := do
  let some deadline := deadline | return ← action
  if deadline.expiredAt (← now) then throw Deadline.exceededStatus
  let result ← GrpcM.ofAsync action.runCatching
  if deadline.expiredAt (← now) then
    if let .ok value := result then GrpcM.ofAsync (discardResult value)
    throw Deadline.exceededStatus
  GrpcM.ofExcept result

/-- Invoke the exact selected entry, preserving the context used for
authorization. Streaming message validation happens on demand. -/
def invoke (registry : Registry) (context : RequestContext) (entry : MethodEntry)
    (preflight : Headers.RequestPreflight) (input : Input)
    (now : BaseIO MonoInstantNs := MonoInstantNs.now) : GrpcM Response := do
  let unaryRequest := fun body => do
    try registry.decodeUnary context preflight body
    catch status =>
      if let some deadline := context.deadline then
        if deadline.expiredAt (← now) then throw Deadline.exceededStatus
      throw status
  let run := fun action => clockBracket context.deadline action Response.cancel now
  match entry, input with
  | { shape := .unary, handler, .. }, .body body =>
      let request ← unaryRequest body
      run do return .unary (← registry.validateUnaryResponse (← handler request))
  | { shape := .serverStreaming, handler, .. }, .body body =>
      let request ← unaryRequest body
      run do return .streaming (← registry.validateServerStreamingResponse (← handler request))
  | { shape := .clientStreaming, handler, .. }, .stream messages =>
      run do
        let response ← handler { toRequestContext := context, messages }
        return .unary (← registry.validateUnaryResponse response)
  | { shape := .bidirectionalStreaming, handler, .. }, .stream messages =>
      run do
        let response ← handler { toRequestContext := context, messages }
        return .streaming (← registry.validateServerStreamingResponse response)
  | _, _ => throw (Status.internal "authorized method and request input disagree")

/-- Standalone calls have no connection scheduler. A timed operation needs
one exact child so the timer can wake a blocked receive, then join it. A
native timer may wake early or cover only a chunk of a very long timeout. -/
private def standalone (owner : Cancellation) (deadline? : Option MonoInstantNs)
    (action : GrpcM α) (discardResult : α → Async Unit) (cancel : Async Unit) : GrpcM α :=
  GrpcM.ofAsyncExcept do
    let some deadline := deadline? | return ← action.runCatching
    let expired : BaseIO Bool := do return deadline.expiredAt (← MonoInstantNs.now)
    if ← expired then
      discard <| owner.cancelWith .deadline
      cancel
      return .error Deadline.exceededStatus
    let task ← action.runCatching.asTask
    let stop (reason : CancellationReason) : Async Unit := do
      discard <| owner.cancelWith reason
      cancel
      if let .ok (.ok value) ← Async.ofTask task then discardResult value
    try
      repeat
        let remaining := deadline.remainingAt (← MonoInstantNs.now)
        if remaining.nanos == 0 then
          stop .deadline
          return .error Deadline.exceededStatus
        let timer ← Selector.sleep (Std.Time.Millisecond.Offset.ofNat remaining.timerChunkMs)
        let selected ← Selectable.one #[
          .case (← Internal.taskSelector task) fun result => pure (some result),
          .case timer fun _ => pure none
        ]
        if let some result := selected then
          if ← expired then
            stop .deadline
            return .error Deadline.exceededStatus
          match result with
          | .ok completed => return completed
          | .error error => return .error (Status.ofIOError error)
    catch error =>
      stop .cancelled
      return .error (Status.ofIOError error)

private def dispatchOwned (registry : Registry) (shape : RpcShape) (metadata : _root_.Http2.Headers)
    (input : Input) (headerDeadline : Option MonoInstantNs) (cancelInput : Async Unit) :
    GrpcM Response := do
  let preflight ← GrpcM.ofExcept (Headers.validateUnaryRequestPreflight metadata)
  let some entry := registry.findEntry? preflight.method
    | throw (Status.unimplemented s!"unknown gRPC method {preflight.method.path}")
  unless entry.shape == shape do
    throw (Status.unimplemented s!"unexpected RPC shape for {preflight.method.path}")
  let owner ← Cancellation.create
  let deadline ← match headerDeadline with
    | some instant => pure (some instant)
    | none => Deadline.fromTimeout? preflight.timeout
  let request : RequestContext := {
    method := preflight.method, metadata, timeout := preflight.timeout, deadline,
    cancellation := owner.signal
  }
  let action : GrpcM Response := do
    request.checkActive
    match ← registry.authorizeRequestHeaders entry request with
    | .reject status => throw status
    | .accept handler =>
        registry.invoke request { entry with handler, requestHeaderHandlerResolver := .registered }
          preflight input
  match ← standalone owner deadline action Response.cancel cancelInput with
  | .unary response => pure (.unary response)
  | .streaming response =>
      let messages := response.messages
      let taken ← IO.mkRef false
      let cancel : Async Unit := do
        unless ← taken.swap true do
          cancelInput
          cancelStream messages
      let guarded := { messages with
        recv? := do
          try
            let item ← standalone owner deadline messages.recv? (fun _ => pure ()) cancel
            if item.isNone then GrpcM.ofAsync cancelInput
            return item
          catch status =>
            GrpcM.ofAsync cancel
            throw status
        cancel := do
          owner.cancel
          GrpcM.ofAsync cancel }
      pure (.streaming { response with messages := guarded })

/-- Streaming input remains owned through the last response receive. A
handler may return before consuming the upload, or forward the input as its
response. Share one take-once callback across those paths and timer expiry. -/
private def dispatch (registry : Registry) (shape : RpcShape) (metadata : _root_.Http2.Headers)
    (input : Input) (headerDeadline : Option MonoInstantNs) : GrpcM Response := do
  let .stream messages := input
    | return ← registry.dispatchOwned shape metadata input headerDeadline (pure ())
  let finished ← IO.mkRef false
  let cancel : Async Unit := do
    unless ← finished.swap true do cancelStream messages
  let owned : MessageStream ByteArray := {
    recv? := do
      let next ← messages.recv?
      if next.isNone then finished.set true
      return next
    cancel := GrpcM.ofAsync cancel }
  let result ← GrpcM.ofAsync <|
    (registry.dispatchOwned shape metadata (.stream owned) headerDeadline cancel).runCatching
  unless result matches .ok (.streaming _) do GrpcM.ofAsync cancel
  GrpcM.ofExcept result

def dispatchUnary (registry : Registry) (metadata : _root_.Http2.Headers)
    (body : ByteArray) (headerDeadline : Option MonoInstantNs := none) :
    GrpcM UnaryResponse := do
  let .unary response ← registry.dispatch .unary metadata (.body body) headerDeadline
    | throw (Status.internal "unexpected response shape")
  pure response

def dispatchServerStreaming (registry : Registry) (metadata : _root_.Http2.Headers)
    (body : ByteArray) (headerDeadline : Option MonoInstantNs := none) :
    GrpcM ServerStreamingResponse := do
  let .streaming response ← registry.dispatch .serverStreaming metadata (.body body) headerDeadline
    | throw (Status.internal "unexpected response shape")
  pure response

def dispatchClientStreaming (registry : Registry) (metadata : _root_.Http2.Headers)
    (messages : MessageStream ByteArray) (headerDeadline : Option MonoInstantNs := none) :
    GrpcM UnaryResponse := do
  let .unary response ← registry.dispatch .clientStreaming metadata (.stream messages) headerDeadline
    | throw (Status.internal "unexpected response shape")
  pure response

def dispatchBidirectionalStreaming (registry : Registry) (metadata : _root_.Http2.Headers)
    (messages : MessageStream ByteArray) (headerDeadline : Option MonoInstantNs := none) :
    GrpcM ServerStreamingResponse := do
  let .streaming response ← registry.dispatch .bidirectionalStreaming metadata (.stream messages) headerDeadline
    | throw (Status.internal "unexpected response shape")
  pure response

/-! ## Registry well-formedness -/

/-- The registered method names, in registration order. -/
def names (registry : Registry) : List MethodName :=
  registry.entries.toList.map MethodEntry.name

/-- A registry is well formed when no method name is registered twice, so
name lookup identifies a unique entry. -/
def WellFormed (registry : Registry) : Prop :=
  registry.names.Nodup

theorem empty_wellFormed : Registry.empty.WellFormed := by
  simp [WellFormed, names, empty, entries]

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

end Grpc
