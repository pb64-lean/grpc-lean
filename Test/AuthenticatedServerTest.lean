import Grpc

open Grpc

namespace Test.AuthenticatedServer

def expect (condition : Bool) (failure : String) : IO Unit := do
  unless condition do throw (IO.userError failure)

def fail (failure : String) : IO α :=
  throw (IO.userError failure)

def expectOk [Repr ε] (result : Except ε α) (description : String) : IO α :=
  match result with
  | .ok value => pure value
  | .error error => fail s!"{description}: {(repr error).pretty}"

def protectedMethod : MethodName := {
  service := "test.authenticated.v1.Service"
  method := "Protected"
}

def publicMethod : MethodName := {
  service := "test.authenticated.v1.Service"
  method := "Public"
}

def identityDecode (data : ByteArray) : Except String ByteArray := .ok data
def identityEncode (data : ByteArray) : Except String ByteArray := .ok data

def tokenMetadata (token : String) : _root_.Http2.Headers :=
  _root_.Http2.Headers.empty.insert "authorization" token

def requestMetadata (method : MethodName) (token? : Option String := none) : _root_.Http2.Headers :=
  let metadata := _root_.Http2.Headers.empty
    |>.insert ":method" "POST"
    |>.insert ":scheme" "http"
    |>.insert ":authority" "127.0.0.1"
    |>.insert ":path" method.path
    |>.insert "content-type" "application/grpc"
    |>.insert "te" "trailers"
  match token? with
  | none => metadata
  | some token => metadata.insert "authorization" token

def context (method : MethodName) (metadata : _root_.Http2.Headers) : IO RequestContext := do
  pure { method, metadata, cancellation := (← Cancellation.create).signal }

def pureAuthenticator : RequestAuthenticator Nat := .pure fun ctx =>
  match ctx.metadata.getLast? "authorization" with
  | some "Bearer good" => .ok 23
  | _ => .error (Status.error .unauthenticated "invalid bearer token")

def pureRegistry (interceptorCalls : IO.Ref Nat) : IO Registry := do
  let registry ← IO.ofExcept <| Registry.empty
    |>.registerAuthenticatedUnaryCodec protectedMethod pureAuthenticator
      identityDecode identityEncode (fun _ principal input =>
        pure (input.push (UInt8.ofNat principal.value)))
  let registry ← IO.ofExcept <| registry.registerUnary publicMethod (fun request =>
      pure { data := request.data, status := Status.ok })
  let registry := registry.withPureRequestHeaderAuthorizer (fun entry ctx =>
      if ctx.metadata.getLast? "x-global-deny" == some "true" then
        .reject (Status.error .permissionDenied "global policy rejected request")
      else
        AuthorizationResult.acceptRegistered entry)
  pure <| registry.withHandlerInterceptor fun entry handler =>
    match entry with
    | { shape := .unary, .. } => fun request => do
        interceptorCalls.modify (fun calls => calls + 1)
        let response ← handler request
        pure { response with data := response.data.push 99 }
    | _ => handler

def testMethodEntryResolver : IO Unit := do
  let handler : UnaryHandler := fun request =>
    pure { data := request.data, status := Status.ok }
  let recorded : MethodEntry := {
    name := publicMethod
    shape := .unary
    handler := handler
  }
  let updated : MethodEntry := { recorded with name := protectedMethod }
  expect (updated.name == protectedMethod)
    "MethodEntry record omission or update changed"

  let explicit : MethodEntry := {
    name := protectedMethod
    shape := .unary
    handler := handler
    requestHeaderHandlerResolver := .pure fun _ => .ok handler
  }
  match explicit.requestHeaderHandlerResolver with
  | .pure resolve =>
      match resolve (← context protectedMethod {}) with
      | .ok _ => pure ()
      | .error status => fail s!"explicit method resolver failed: {status.messageD}"
  | _ => fail "explicit MethodEntry resolver initialization changed"

def expectUnaryHandler (entry : MethodEntry) (decision : AuthorizationResult entry)
    (description : String) : IO UnaryHandler := do
  match decision with
  | .reject status => fail s!"{description}: {status.code}: {status.messageD}"
  | .accept handler =>
      let resolved := { entry with handler := handler }
      match resolved.handlerFor? .unary with
      | some unary => pure unary
      | none => fail s!"{description}: resolved entry was not unary"

def testPureAuthenticationAndComposition : IO Unit := do
  let interceptorCalls ← IO.mkRef 0
  let registry ← pureRegistry interceptorCalls
  let some entry := registry.findEntry? protectedMethod
    | fail "protected entry was not registered"
  expect (!registry.usesEffectfulRequestHeaderResolution entry)
    "pure method authentication was classified as effectful"

  let resolve (metadata : _root_.Http2.Headers) : IO (AuthorizationResult entry) := do
    let some decision := registry.authorizePure? entry (← context protectedMethod metadata)
      | fail "pure authenticated entry did not expose an inline resolver"
    match decision with
    | .error status => pure (.reject status)
    | .ok accepted => pure accepted.val
  let handler ← expectUnaryHandler entry (← resolve (tokenMetadata "Bearer good"))
    "resolve valid pure authentication"
  let response ← expectOk (← handler {
      toRequestContext := ← context protectedMethod (tokenMetadata "Bearer good")
      data := ByteArray.mk #[1, 2]
    } |>.runBlocking) "run resolved authenticated handler"
  expect (response.data == ByteArray.mk #[1, 2, 23, 99])
    "local authentication, global authorization, or interception ran out of order"
  expect ((← interceptorCalls.get) == 1)
    "effective-handler interceptor did not wrap the resolved handler"

  match ← resolve (tokenMetadata "Bearer bad") with
  | .reject status =>
      expect (status.code == .unauthenticated)
        "pure authentication failure returned the wrong status"
  | .accept _ => fail "invalid token resolved an authenticated handler"

  match ← resolve (tokenMetadata "Bearer good" |>.insert "x-global-deny" "true") with
  | .reject status =>
      expect (status.code == .permissionDenied)
        "global authorizer did not compose after local authentication"
  | .accept _ => fail "global policy rejection was bypassed"

  let some fallback := entry.handlerFor? .unary
    | fail "protected fallback entry was not unary"
  let fallbackResult ← fallback {
    toRequestContext := ← context protectedMethod (tokenMetadata "Bearer good")
    data := ByteArray.mk #[7]
  } |>.runBlocking
  match fallbackResult with
  | .error status =>
      expect (status.code == .unauthenticated)
        "authenticated entry fallback did not fail closed"
  | .ok _ => fail "authenticated entry fallback was callable without authentication"

def testMethodLocalIsolation : IO Unit := do
  let interceptorCalls ← IO.mkRef 0
  let registry ← pureRegistry interceptorCalls
  let some publicEntry := registry.findEntry? publicMethod
    | fail "public entry was not registered"
  expect (!registry.usesEffectfulRequestHeaderResolution publicEntry)
    "public entry inherited unrelated authentication scheduling"
  let some (.ok decision) := registry.authorizePure? publicEntry (← context publicMethod {})
    | fail "public entry lost the registered-handler fast path"
  let handler ← expectUnaryHandler publicEntry decision.val
    "resolve public entry"
  let response ← expectOk (← handler {
      toRequestContext := ← context publicMethod (_root_.Http2.Headers.empty)
      data := ByteArray.mk #[4]
    } |>.runBlocking) "run public handler"
  expect (response.data == ByteArray.mk #[4, 99])
    "public handler did not retain effective-handler interception"

def testEffectfulAuthentication : IO Unit := do
  let calls ← IO.mkRef 0
  let authenticator : RequestAuthenticator Nat := .effectful fun _ => do
    calls.modify (fun count => count + 1)
    pure 31
  let registry ← IO.ofExcept <| Registry.empty.registerAuthenticatedUnaryCodec protectedMethod authenticator
    identityDecode identityEncode (fun _ principal input =>
      pure (input.push (UInt8.ofNat principal.value)))
  let some entry := registry.findEntry? protectedMethod
    | fail "effectful protected entry was not registered"
  expect (registry.usesEffectfulRequestHeaderResolution entry)
    "effectful method authentication was not classified per entry"
  expect (registry.authorizePure? entry (← context protectedMethod {})).isNone
    "effectful method exposed a pure header resolver"

  let decision ← expectOk
    (← registry.authorizeRequestHeaders entry (← context protectedMethod {}) |>.runBlocking)
    "run effectful method authentication"
  let handler ← expectUnaryHandler entry decision "resolve effectful authentication"
  let response ← expectOk (← handler {
      toRequestContext := ← context protectedMethod (_root_.Http2.Headers.empty)
      data := ByteArray.mk #[5]
    } |>.runBlocking) "run effectfully authenticated handler"
  expect (response.data == ByteArray.mk #[5, 31])
    "effectfully authenticated principal was not delivered"
  expect ((← calls.get) == 1)
    "effectful authenticator did not run exactly once"

/-- Model a reset while a local lookup is in progress. A late successful
lookup must not start a second external operation for the cancelled call. -/
def testCancellationBetweenPolicies : IO Unit := Std.Async.Async.block do
  let owner ← Cancellation.create
  let ctx : RequestContext := {
    method := protectedMethod, metadata := {}, cancellation := owner.signal }
  let started ← IO.Promise.new
  let release ← IO.Promise.new
  let entered ← IO.mkRef false
  let authenticator : RequestAuthenticator Unit := .effectful fun _ => do
    started.resolve ()
    GrpcM.awaitPromise release
  let registry ← IO.ofExcept <| Registry.empty.registerAuthenticatedUnaryCodec
    protectedMethod authenticator identityDecode identityEncode (fun _ _ input => pure input)
  let registry := registry.withRequestHeaderAuthorizer fun entry _ => do
    entered.set true
    return .accept entry.handler
  let some entry := registry.findEntry? protectedMethod | fail "missing protected method"
  let task ← (registry.authorizeRequestHeaders entry ctx).runCatching.toIO
  discard <| Std.Async.Async.ofTask started.result?
  discard <| owner.cancelWith .peerReset
  release.resolve ()
  let decision ← Std.Async.Async.ofAsyncTask task
  expect (!(← entered.get)) "cancelled local lookup started the global policy"
  let .error status := decision | fail "cancelled lookup returned a handler"
  expect (status.code == .cancelled) "policy transition lost the cancellation reason"

def testCheckedRegistrationRejectsShadowing : IO Unit := do
  let base ← IO.ofExcept <| Registry.empty.registerUnary protectedMethod fun request =>
    pure { data := request.data.push 88, status := Status.ok }
  let checked := base.registerAuthenticatedUnaryCodec protectedMethod pureAuthenticator
    identityDecode identityEncode (fun _ principal input =>
      pure (input.push (UInt8.ofNat principal.value)))
  match checked with
  | .error duplicate =>
      expect (duplicate.name == protectedMethod)
        "checked authenticated registration reported the wrong collision"
  | .ok _ => fail "checked authenticated registration appended a shadowed method"
  expect (base.entries.size == 1)
    "failed checked registration changed the source registry"
  let some original := base.findUnary? protectedMethod
    | fail "original handler disappeared after duplicate rejection"
  let response ← expectOk (← original {
      toRequestContext := ← context protectedMethod (_root_.Http2.Headers.empty)
      data := ByteArray.mk #[1]
    } |>.runBlocking) "run original handler after duplicate rejection"
  expect (response.data == ByteArray.mk #[1, 88])
    "duplicate authenticated registration shadowed the original handler"

  match base.ensureMethodsAvailable #[publicMethod, protectedMethod] with
  | .error duplicate =>
      expect (duplicate.name == protectedMethod)
        "batch preflight reported the wrong existing collision"
  | .ok _ => fail "batch preflight accepted an existing method collision"
  match Registry.empty.ensureMethodsAvailable
      #[protectedMethod, publicMethod, protectedMethod] with
  | .error duplicate =>
      expect (duplicate.name == protectedMethod)
        "batch preflight reported the wrong within-batch duplicate"
  | .ok _ => fail "batch preflight accepted an internal duplicate"
  let preflighted ← match Registry.empty.ensureMethodsAvailable
      #[protectedMethod, publicMethod] with
    | .ok registry => pure registry
    | .error _ => fail "batch preflight rejected distinct available methods"
  expect (preflighted.entries.isEmpty)
    "successful registration preflight mutated the registry"

def testDirectDispatchAuthenticates : IO Unit := do
  let registry ← IO.ofExcept <| Registry.empty.registerAuthenticatedUnaryCodec
    protectedMethod pureAuthenticator identityDecode identityEncode
    (fun _ principal input => pure (input.push (UInt8.ofNat principal.value)))
  let body ← expectOk (Message.encode { data := ByteArray.mk #[6] })
    "encode direct-dispatch request"
  let accepted ← expectOk (← registry.dispatchUnary
    (requestMetadata protectedMethod (some "Bearer good")) body |>.runBlocking) "direct authorization"
  expect (accepted.data == ByteArray.mk #[6, 23]) "direct dispatch lost authenticated principal"
  match ← registry.dispatchUnary (requestMetadata protectedMethod) body |>.runBlocking with
  | .error status =>
      expect (status.code == .unauthenticated) "missing credentials returned the wrong status"
  | .ok _ => fail "direct dispatch bypassed authentication"

end Test.AuthenticatedServer

def main : IO Unit := do
  Test.AuthenticatedServer.testMethodEntryResolver
  Test.AuthenticatedServer.testPureAuthenticationAndComposition
  Test.AuthenticatedServer.testMethodLocalIsolation
  Test.AuthenticatedServer.testEffectfulAuthentication
  Test.AuthenticatedServer.testCancellationBetweenPolicies
  Test.AuthenticatedServer.testCheckedRegistrationRejectsShadowing
  Test.AuthenticatedServer.testDirectDispatchAuthenticates
  IO.println "gRPC authenticated server registration tests passed"
