import Std.Async.Timer
import Grpc

-- The authorizer matches on a method entry whose handler type depends on it.
set_option backward.do.legacy true

open Grpc

namespace Test.EarlyAuthentication

def expect (condition : Bool) (failure : String) : IO Unit := do
  unless condition do throw (IO.userError failure)

def fail (failure : String) : IO α :=
  throw (IO.userError failure)

def expectOk [Repr ε] (result : Except ε α) (description : String) : IO α :=
  match result with
  | .ok value => pure value
  | .error error => fail s!"{description}: {(repr error).pretty}"

def method : MethodName := {
  service := "test.authentication.v1.AuthenticationService"
  method := "Check"
}

def metadata (authorization? : Option String) : _root_.Http2.Headers :=
  let value := _root_.Http2.Headers.empty
    |>.insert ":method" "POST"
    |>.insert ":scheme" "http"
    |>.insert ":authority" "127.0.0.1"
    |>.insert ":path" method.path
    |>.insert "content-type" "application/grpc"
    |>.insert "te" "trailers"
  match authorization? with
  | none => value
  | some authorization => value.insert "authorization" authorization

def headersFrame (authorization? : Option String) (streamId : Nat := 1) : IO _root_.Http2.Frame := do
  let encoded ← expectOk (_root_.Http2.Hpack.encodeHeaderBlock {} (metadata authorization?))
    "encode request headers"
  pure {
    header := {
      length := encoded.1.size
      frameType := .headers
      flags := _root_.Http2.FrameFlag.endHeaders
      streamId
    }
    payload := encoded.1
  }

def headersFrameFor (requestMetadata : _root_.Http2.Headers) (streamId : Nat := 1) : IO _root_.Http2.Frame := do
  let encoded ← expectOk (_root_.Http2.Hpack.encodeHeaderBlock {} requestMetadata)
    "encode request headers"
  pure {
    header := {
      length := encoded.1.size
      frameType := .headers
      flags := _root_.Http2.FrameFlag.endHeaders
      streamId
    }
    payload := encoded.1
  }

def replaceHeaderValue (source : _root_.Http2.Headers) (name value : String) : _root_.Http2.Headers :=
  let normalized := _root_.Http2.Header.normalizeName name
  source.map fun header =>
    if header.name == normalized then { header with value := value } else header

def dataFrame (payload : ByteArray) (streamId : Nat := 1) : _root_.Http2.Frame := {
  header := {
    length := payload.size
    frameType := .data
    flags := _root_.Http2.FrameFlag.endStream
    streamId
  }
  payload
}

def rejectedStatus (frames : Array _root_.Http2.Frame) : IO Status := do
  let some frame := frames.find? fun frame =>
      frame.header.frameType == .headers
        && _root_.Http2.FrameFlag.has frame.header.flags _root_.Http2.FrameFlag.endStream
    | fail "authorization rejection did not emit trailers"
  let decoded ← expectOk (_root_.Http2.Hpack.decodeHeaderBlock {} frame.payload)
    "decode authorization rejection"
  expectOk (Headers.statusFromTrailers decoded.headers)
    "decode authorization rejection status"
def frameData (frames : Array _root_.Http2.Frame) : ByteArray :=
  frames.foldl (init := ByteArray.empty) fun body frame =>
    if frame.header.frameType == .data then body.append frame.payload else body

def authenticatedRegistry (authorizerCalls handlerCalls : IO.Ref Nat) : IO Registry := do
  let registry ← IO.ofExcept <| Registry.empty
    |>.withMaxReceiveMessageSize 1
    |>.registerUnary method (fun _ => do
      handlerCalls.modify (fun calls => calls + 1000)
      throw (Status.internal "registry fallback handler must not run"))
  pure <| registry.withRequestHeaderAuthorizer fun entry context => do
    let metadata := context.metadata
    authorizerCalls.modify (fun calls => calls + 1)
    if entry.name != method then
      throw (Status.internal "authorizer received the wrong method")
    match (metadata.getAll "authorization").back? with
    | some "TestScheme local-test-token" =>
        let resolvedSession := 23
        match entry with
        | { shape := .unary, .. } =>
            pure (.accept fun request => do
              unless request.metadata == metadata do
                throw (Status.internal "dispatch changed authorized metadata")
              unless ← request.cancellation.same context.cancellation do
                throw (Status.internal "dispatch changed authorized cancellation signal")
              handlerCalls.modify (fun calls => calls + 1)
              pure {
                data := request.data.push (UInt8.ofNat resolvedSession)
                status := Status.ok
              })
        | _ => throw (Status.internal "authorizer expected a unary method entry")
    | _ => throw (Status.error .unauthenticated "invalid local access token")

def pureAuthenticatedRegistry (handlerCalls : IO.Ref Nat) : IO Registry := do
  let registry ← IO.ofExcept <| Registry.empty
    |>.withMaxReceiveMessageSize 1
    |>.registerUnary method (fun _ => do
      handlerCalls.modify (fun calls => calls + 1000)
      throw (Status.internal "registry fallback handler must not run"))
  pure <| registry.withPureRequestHeaderAuthorizer fun entry context =>
    let requestMetadata := context.metadata
    if entry.name != method then
      .reject (Status.internal "pure authorizer received the wrong method")
    else
      match (requestMetadata.getAll "authorization").back? with
      | some "TestScheme local-test-token" =>
          let resolvedSession := 23
          match entry with
          | { shape := .unary, .. } =>
              .accept fun request => do
                unless request.metadata == requestMetadata do
                  throw (Status.internal "dispatch changed authorized metadata")
                unless ← request.cancellation.same context.cancellation do
                  throw (Status.internal "dispatch changed authorized cancellation signal")
                handlerCalls.modify (fun calls => calls + 1)
                pure {
                  data := request.data.push (UInt8.ofNat resolvedSession)
                  status := Status.ok
                }
          | _ => .reject (Status.internal "pure authorizer expected a unary method entry")
      | _ => .reject (Status.error .unauthenticated "invalid local access token")

partial def waitUntil (description : String) (remaining : Nat)
    (condition : IO Bool) : IO Unit := do
  if ← condition then
    pure ()
  else if remaining == 0 then
    fail description
  else
    IO.sleep 1
    waitUntil description (remaining - 1) condition
def testAuthorizerInstallersAreLastWins : IO Unit := do
  let base ← IO.ofExcept <| Registry.empty.registerUnary method fun request =>
    pure { data := request.data, status := Status.ok }
  let some entry := base.findEntry? method
    | fail "registered unary entry was not found"
  let effectful : RequestHeaderAuthorizer := fun _ _ =>
    pure (.reject (Status.error .unauthenticated "effectful"))
  let bounded : PureRequestHeaderAuthorizer := fun _ _ =>
    .reject (Status.error .permissionDenied "pure")

  let context : RequestContext := {
    method, metadata := metadata none, cancellation := (← Cancellation.create).signal }
  let pureLast := (base.withRequestHeaderAuthorizer effectful)
    |>.withPureRequestHeaderAuthorizer bounded
  let pureDecision ← expectOk
    (← pureLast.authorizeRequestHeaders entry context |>.runBlocking)
    "run last-installed pure authorizer"
  match pureDecision with
  | .reject status =>
      expect (status.code == .permissionDenied)
        "effectful authorizer remained active after pure installation"
  | .accept _ => fail "last-installed pure rejection was ignored"

  let effectfulLast := (base.withPureRequestHeaderAuthorizer bounded)
    |>.withRequestHeaderAuthorizer effectful
  let effectfulDecision ← expectOk
    (← effectfulLast.authorizeRequestHeaders entry context |>.runBlocking)
    "run last-installed effectful authorizer"
  match effectfulDecision with
  | .reject status =>
      expect (status.code == .unauthenticated)
        "pure authorizer remained active after effectful installation"
  | .accept _ => fail "last-installed effectful rejection was ignored"


def readyState : Grpc.Http2.Connection.State :=
  let initial := Grpc.Http2.Connection.initialState
  {
    initial with
    protocol := {
      initial.protocol with
      prefaceReceived := true
      receivedSettings := true
    }
  }

/-- The reader returns from END_HEADERS with the committed capability,
without scheduling a policy task or allocating an undecoded DATA prefix. -/
private def expectInline (state : Grpc.Http2.Connection.State) : IO Unit := do
  expect (state.callOwnerCount == 1 && state.startingCalls == 0 &&
      state.activeDispatches.size == 1 && state.callTasksStarted == 1 &&
      state.retiringTasksStarted == 0) "inline authorization must use only the call task"
  let some pending := state.streams[0]? | fail "missing pending unary body"
  expect (state.streams.size == 1 && pending.authorization.isSome && pending.body.isEmpty &&
      pending.decodeState.buffered.isEmpty && state.activeRequestStreams.isEmpty)
    "inline policy returned with an uncommitted or staged request"

def testInlineMethods : IO Unit := do
  let entered ← IO.mkRef false
  let unexpected : UnaryHandler := fun _ => do
    entered.set true
    throw (Status.internal "handler ran without a request body")
  let plain ← IO.ofExcept <| Registry.empty.registerUnary method unexpected
  let auth : RequestAuthenticator Unit := .pure fun _ => .ok ()
  let protectedRegistry ← IO.ofExcept <| Registry.empty.registerAuthenticated method .unary
    auth fun _ => unexpected
  for registry in [plain, protectedRegistry] do
    let state ← Std.Mutex.new readyState
    let task ← try
      let wire ← expectOk (_root_.Http2.Frame.encode (← headersFrame none)) "encode headers"
      discard <| expectOk (← (Grpc.Http2.Connection.processBytesSharedWithOwned
        registry state wire (fun _ => pure ())).block) "commit inline headers"
      let pending ← state.atomically get
      expectInline pending
      let some owner := pending.activeDispatches[0]? | fail "missing inline call task"
      expect (!(← IO.hasFinished owner.task)) "call completed before DATA"
      pure owner.task
    finally
      discard <| (Grpc.Http2.Connection.cancelActiveSharedOwned state).block
    expect ((← IO.hasFinished task) && (← state.atomically get).callOwnerCount == 0)
      "disconnect did not join the pending body owner"
    expect (!(← entered.get)) "disconnect released an incomplete request into its handler"

def testOwnedConnectionAuthenticatesAtHeaders (purePolicy : Bool := false) : IO Unit := do
  let rejectedAuthorizerCalls ← IO.mkRef 0
  let rejectedHandlerCalls ← IO.mkRef 0
  let rejectedRegistry ←
    if purePolicy then pureAuthenticatedRegistry rejectedHandlerCalls
    else authenticatedRegistry rejectedAuthorizerCalls rejectedHandlerCalls
  let expectedAuthorizerCalls := if purePolicy then 0 else 1
  let rejectedState ← Std.Mutex.new readyState
  let rejectedFrames ← IO.mkRef (#[] : Array _root_.Http2.Frame)
  let emitRejected (frames : Array _root_.Http2.Frame) : IO Unit :=
    rejectedFrames.modify fun emitted => emitted.append frames
  try
    let headers ← headersFrame none
    let headerWire ← expectOk (_root_.Http2.Frame.encode headers)
      "encode unauthenticated request headers"
    discard <| expectOk (← Std.Async.Async.block <|
      Grpc.Http2.Connection.processBytesSharedWithOwned
        rejectedRegistry rejectedState headerWire emitRejected)
      "reject unauthenticated request headers"
    waitUntil "header rejection did not finish" 3000 do
      return !(← rejectedFrames.get).isEmpty
    expect ((← rejectedAuthorizerCalls.get) == expectedAuthorizerCalls)
      "request-header authorizer did not run exactly once at END_HEADERS"
    if purePolicy then
      let rejected ← rejectedState.atomically get
      expect (rejected.callTasksStarted == 0 && rejected.callOwnerCount == 0 &&
          rejected.streams.isEmpty) "pure rejection allocated a task or retained a reservation"
    expect ((← rejectedHandlerCalls.get) == 0)
      "unauthenticated headers entered the RPC handler"
    let status ← rejectedStatus (← rejectedFrames.get)
    expect (status.code == .unauthenticated)
      "header-time rejection emitted the wrong gRPC status"
    let responseHeaderCount := (← rejectedFrames.get).countP
      (fun frame => frame.header.frameType == .headers)

    let bodyWire ← expectOk
      (_root_.Http2.Frame.encode (dataFrame (ByteArray.mk #[0xff, 0x00, 0x01])))
      "encode rejected request body"
    discard <| expectOk (← Std.Async.Async.block <|
      Grpc.Http2.Connection.processBytesSharedWithOwned
        rejectedRegistry rejectedState bodyWire emitRejected)
      "drain rejected request body"
    expect ((← rejectedAuthorizerCalls.get) == expectedAuthorizerCalls)
      "draining rejected DATA repeated request authorization"
    expect ((← rejectedHandlerCalls.get) == 0)
      "rejected request DATA reached the RPC handler"
    expect ((← rejectedFrames.get).countP
        (fun frame => frame.header.frameType == .headers) == responseHeaderCount)
      "draining rejected DATA emitted a second application response"
  finally
    discard <| Std.Async.Async.block <|
      Grpc.Http2.Connection.cancelActiveSharedOwned rejectedState

  let acceptedAuthorizerCalls ← IO.mkRef 0
  let acceptedHandlerCalls ← IO.mkRef 0
  let acceptedRegistry ←
    if purePolicy then pureAuthenticatedRegistry acceptedHandlerCalls
    else authenticatedRegistry acceptedAuthorizerCalls acceptedHandlerCalls
  let acceptedState ← Std.Mutex.new readyState
  let acceptedFrames ← IO.mkRef (#[] : Array _root_.Http2.Frame)
  let emitAccepted (frames : Array _root_.Http2.Frame) : IO Unit :=
    acceptedFrames.modify fun emitted => emitted.append frames
  try
    let headers ← headersFrame (some "TestScheme local-test-token")
    let headerWire ← expectOk (_root_.Http2.Frame.encode headers)
      "encode authenticated request headers"
    discard <| expectOk (← Std.Async.Async.block <|
      Grpc.Http2.Connection.processBytesSharedWithOwned
        acceptedRegistry acceptedState headerWire emitAccepted)
      "authorize request headers"
    if purePolicy then
      expectInline (← acceptedState.atomically get)
    else
      waitUntil "accepted method was not committed" 3000 do
        return (← acceptedState.atomically get).streams.any (·.authorization.isSome)
    expect ((← acceptedAuthorizerCalls.get) == expectedAuthorizerCalls)
      "accepted request was not authorized exactly once"
    expect ((← acceptedHandlerCalls.get) == 0)
      "accepted headers entered the handler before request DATA"

    let requestMessage ← expectOk (Message.encode { data := ByteArray.mk #[1] })
      "encode authenticated request"
    let bodyWire ← expectOk (_root_.Http2.Frame.encode (dataFrame requestMessage))
      "encode authenticated request DATA"
    discard <| expectOk (← Std.Async.Async.block <|
      Grpc.Http2.Connection.processBytesSharedWithOwned
        acceptedRegistry acceptedState bodyWire emitAccepted)
      "dispatch authenticated request"
    waitUntil "authenticated response did not finish" 1000 do
      pure <| (← acceptedFrames.get).any fun frame =>
        frame.header.frameType == .headers
          && _root_.Http2.FrameFlag.has frame.header.flags
            _root_.Http2.FrameFlag.endStream
    expect ((← acceptedAuthorizerCalls.get) == expectedAuthorizerCalls)
      "authenticated dispatch repeated header authorization"
    expect ((← acceptedHandlerCalls.get) == 1)
      "authenticated dispatch did not use the captured handler capability"
    let messages ← expectOk (Message.decodeAll (frameData (← acceptedFrames.get)))
      "decode authenticated response"
    expect (messages.size == 1
        && messages[0]!.data == ByteArray.mk #[1, 23])
      "authenticated response lost the state resolved at END_HEADERS"
  finally
    discard <| Std.Async.Async.block <|
      Grpc.Http2.Connection.cancelActiveSharedOwned acceptedState

/-- An authorization callback may return acceptance after its stream owner has
been cancelled; the managed commit must not publish that capability. -/
def testLateAuthorizationCannotDispatch : IO Unit := do
  let started ← IO.mkRef false
  let release ← IO.mkRef false
  let handlerCalls ← IO.mkRef 0
  let registry ← IO.ofExcept <| Registry.empty.registerUnary method fun request => do
      handlerCalls.modify (· + 1)
      pure { data := request.data, status := Status.ok }
  let registry := registry.withRequestHeaderAuthorizer
    fun entry _ => do
      started.set true
      while !(← release.get) do GrpcM.ofAsync (Std.Async.sleep 1)
      pure (.accept entry.handler)
  let state ← Std.Mutex.new readyState
  let emitted ← IO.mkRef (#[] : Array _root_.Http2.Frame)
  let emit (frames : Array _root_.Http2.Frame) : IO Unit :=
    emitted.modify (·.append frames)
  let headerWire ← expectOk (_root_.Http2.Frame.encode (← headersFrame none))
    "encode delayed authorization headers"
  let owner ← Std.Async.Async.toIO <|
    Grpc.Http2.Connection.processBytesSharedWithOwned registry state headerWire emit
  try
    waitUntil "authorization did not start" 1000 started.get
    Grpc.Http2.Connection.signalCancelActiveShared state
    release.set true
    discard <| expectOk (← Std.Async.Async.block <| Std.Async.Async.ofAsyncTask owner)
      "finish cancelled authorization"
    expect ((← handlerCalls.get) == 0) "late authorization invoked a handler"
    expect (← state.atomically do
      pure ((← get).streams.all (fun stream => stream.authorization.isNone)))
      "late authorization committed a dispatch capability"
  finally
    release.set true
    discard <| Std.Async.Async.block <|
      Grpc.Http2.Connection.cancelActiveSharedOwned state

end Test.EarlyAuthentication

def main : IO Unit := do
  Test.EarlyAuthentication.testInlineMethods
  Test.EarlyAuthentication.testAuthorizerInstallersAreLastWins
  Test.EarlyAuthentication.testOwnedConnectionAuthenticatesAtHeaders
  Test.EarlyAuthentication.testOwnedConnectionAuthenticatesAtHeaders true
  Test.EarlyAuthentication.testLateAuthorizationCannotDispatch
  IO.println "gRPC early-authentication tests passed"
