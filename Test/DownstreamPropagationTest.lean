module

import Grpc
import all Grpc.Http2.Connection

open Grpc Std.Async

namespace DownstreamPropagationTest

-- RPC instants, channel-close instants, durations and signallers are distinct.
example (_connection : Client.Connection) (_driver : UnaryCall.DeadlineDriver)
    (_owner : Cancellation) (_ms : CloseDeadlineMs) (_duration : DurationNs) : True := by
  fail_if_success have _ : CallScope := { deadline := some _ms }
  fail_if_success have _ : CallScope := { deadline := some _duration }
  fail_if_success have _ : CallScope := { cancellation := some _owner }
  fail_if_success have _ := Client.deadlineSelector (0 : Nat)
  fail_if_success have _ := Client.startBefore _connection "/" _ms none (fun _ => {})
  fail_if_success have _ := _driver.arm _ms
  fail_if_success have _ := UnaryCall.Lifecycle.Command.start (Handle := Unit) (0 : Nat)
  trivial

private def expect (ok : Bool) (msg : String) : IO Unit := do
  unless ok do throw (IO.userError msg)

private def check [Repr ε] (r : Except ε α) : IO α := do
  match r with
  | .ok value => return value
  | .error error => throw (IO.userError s!"unexpected failure: {repr error}")

private def observe (event : Grpc.Internal.OneShot α) (description : String) : IO α := do
  let deadline ← Grpc.Internal.deadlineAfterMs (some 4000)
  let some value ← (Grpc.Internal.selectUntil event.selector deadline).block
    | throw (IO.userError s!"timeout waiting for {description}")
  return value

private def waitFor (condition : IO Bool) (description : String) : IO Unit := do
  for _ in [:3000] do
    if ← condition then return
    IO.sleep 1
  throw (IO.userError s!"timeout waiting for {description}")

private def method : MethodName := ⟨"scope.test.Service", "Forward"⟩

private def withServer (handler : UnaryHandler)
    (body : Server.Instance → IO Unit) : IO Unit := do
  let registry ← check <| Registry.empty.registerUnary method handler
  let server ← Server.serve registry {
    address := Server.loopback 0, maxConcurrentStreams := some 1 }
  try body server
  finally
    Server.shutdown server
    Server.wait server (some 0)

private def withEndpoint (handler : UnaryHandler)
    (body : Server.Instance → Client.Connection → IO Unit) : IO Unit :=
  withServer handler fun server => do
    let client ← Client.connect { address := server.localAddress }
    try body server client finally (Client.close client).block

private def endpointOf (server : Server.Instance) : IO Endpoint := do
  let .v4 address := server.localAddress | throw (IO.userError "expected loopback IPv4")
  check <| Endpoint.parse s!"http://127.0.0.1:{address.port}"

private def codec (bytes : ByteArray) : Except Unit ByteArray := .ok bytes

private abbrev Forward := RequestContext → ByteArray → Async (Except Status ByteArray)

private def withForwarder (managed : Bool) (backend : UnaryHandler)
    (body : Forward → IO Unit) : IO Unit := do
  if managed then
    withServer backend fun server => do
      let some entry := CredentialEntry.of? "x-outgoing" "chosen"
        | throw (IO.userError "invalid outbound credential")
      let channel ← ManagedChannel.create {
        endpoint := ← endpointOf server, credentials := .ofEntries #[entry] }
      try
        body fun ctx data => do
          let result ← channel.unaryAsync method codec codec data { scope := ctx.downstream }
          return result.mapError CallError.toStatus
      finally
        check (← channel.closeAsync.block)
  else
    withEndpoint backend fun _ downstream => do
      body fun ctx data => do
        let outgoing : Client.CallOptions := {
          metadata := _root_.Http2.Headers.empty.insert "x-outgoing" "chosen" }
        return (← Client.call downstream method.path data (outgoing.propagating ctx)).map Prod.snd
      expect (← downstream.state.atomically do return (← get).calls.isEmpty)
        "downstream cancellation did not finish its exact stream"

/-- The outer caller acts as a raw peer for the deadline case. Only the
server owns that timer, so a client-side reset cannot mask its reason. -/
private def testTwoHops (managed : Bool) (reason : Grpc.CancellationReason) : IO Unit := do
  let reached ← Grpc.Internal.OneShot.new (α := RequestContext)
  let downstreamStopped ← Grpc.Internal.OneShot.new (α := Grpc.CancellationReason)
  let forwarded ← Grpc.Internal.OneShot.new (α := Code × Grpc.CancellationReason)
  let backend : UnaryHandler := fun request => do
    discard <| reached.resolve request.toRequestContext
    let observed ← GrpcM.ofAsync request.cancellation.wait
    discard <| downstreamStopped.resolve observed
    throw observed.toStatus
  withForwarder managed backend fun forward => do
    let proxy : UnaryHandler := fun request => do
      let result ← GrpcM.ofAsync <| forward request.toRequestContext request.data
      let code := match result with
        | .error status => status.code
        | .ok _ => Code.ok
      let observed ← GrpcM.ofAsync request.cancellation.wait
      discard <| forwarded.resolve (code, observed)
      throw observed.toStatus
    withEndpoint proxy fun server upstream => do
      let incoming := _root_.Http2.Headers.empty
        |>.insert "authorization" "must-stay-inbound" |>.insert "x-incoming" "private"
      let call ← if reason == .deadline then do
          let limit := (← MonoInstantNs.now).add (.ofMilliseconds 800)
          let .ok call ← (Client.startBefore upstream method.path limit none
              (fun timeout => { timeout, metadata := incoming })).block
            | throw (IO.userError "failed to send deadline-bearing request")
          pure call
        else check (← (Client.start upstream method.path { metadata := incoming }).block)
      check (← (call.send "request".toUTF8).block)
      check (← call.closeSend.block)
      let ctx ← observe reached "downstream handler entry"
      expect ((ctx.metadata.get? "authorization").isNone &&
        (ctx.metadata.get? "x-incoming").isNone &&
        ctx.metadata.get? "x-outgoing" == some "chosen") "inbound metadata crossed hops"
      if reason == .deadline then
        let some timeout := ctx.timeout | throw (IO.userError "missing downstream timeout")
        expect (timeout.toNanoseconds ≤ 800_000_000 + timeout.unit.nanoseconds)
          "downstream timeout exceeded the caller budget"
      else
        expect (ctx.timeout.isSome == managed && ctx.deadline.isSome == managed)
          "downstream setup lost the managed default or bounded a raw unbounded call"
        if reason == .shutdown then
          Server.shutdown server
          Server.wait server (some 0)
        else call.cancel.block
      let (code, inboundReason) ← observe forwarded "downstream result in the proxy"
      expect (inboundReason == reason && code == reason.toStatus.code)
        s!"wrong forwarding result for {repr reason}: {repr inboundReason}, {repr code}"
      let childReason ← observe downstreamStopped "backend cancellation"
      expect (childReason == .peerReset || (reason == .deadline && childReason == .deadline))
        s!"downstream stream did not stop with its parent: {repr childReason}"
      discard <| call.finish.block

private def waitForCapacity (client : Client.Connection) : IO Unit :=
  waitFor (client.wakeup.state.atomically do return !(← get).consumers.toArray.isEmpty)
    "suspended capacity waiter"

private def expectNoWaiters (owner : Cancellation) : IO Unit := do
  expect ((← Cancellation.TestSupport.registeredWaiters owner) == 0)
    "downstream completion retained a live parent registration"

/-- Both credential setup and capacity waiting consume the original budget.
Check the header decoded by the actual server against the instant before
the last occupied stream was released. -/
private def testAdmissionBudget : IO Unit := do
  let observed ← IO.mkRef (#[] : Array RequestContext)
  let echo : UnaryHandler := fun request => do
    observed.modify (·.push request.toRequestContext)
    return { data := request.data }
  withEndpoint echo fun server client => do
    waitFor (client.state.atomically do
      return (← get).protocol.peerSettings.maxConcurrentStreams == some 1) "peer SETTINGS"
    let endpoint ← endpointOf server
    let parent ← Cancellation.create
    let holder ← check (← (Client.start client method.path).block)
    let deadline := (← MonoInstantNs.now).add (.ofMilliseconds 5000)
    let inbound : RequestContext := {
      method, metadata := _root_.Http2.Headers.empty.insert "authorization" "inbound"
      deadline := some deadline, cancellation := parent.signal }
    let providerEntered ← Grpc.Internal.OneShot.new (α := CallScope)
    let allowCredentials ← Grpc.Internal.OneShot.new (α := Unit)
    let some entry := CredentialEntry.bearer? "fresh-token" | throw (IO.userError "bad credential")
    let credentials := CallCredentials.ofAsyncProvider fun scope => do
      discard <| providerEntered.resolve scope
      let .ok () ← scope.awaitSelector allowCredentials.selector | return #[]
      return #[entry]
    let pending ← Async.toIO <| UnaryCall.unaryScoped client { endpoint, credentials }
      inbound.downstream method codec codec "hello".toUTF8
    let setup ← observe providerEntered "credential setup"
    let some signal := setup.cancellation | throw (IO.userError "missing provider signal")
    expect (setup.deadline == some deadline && (← signal.same parent.signal))
      "credentials got a fresh budget or a different signal"
    IO.sleep 75
    discard <| allowCredentials.resolve ()
    waitForCapacity client
    IO.sleep 75
    let beforeRelease ← MonoInstantNs.now
    holder.cancel.block
    discard <| holder.finish.block
    let reply ← check (← pending.block)
    expect (reply == "hello".toUTF8) "typed downstream call failed"
    expectNoWaiters parent
    let some first := (← observed.get)[0]? | throw (IO.userError "missing admitted request")
    let some timeout := first.timeout | throw (IO.userError "missing typed downstream budget")
    expect (timeout.toNanoseconds ≤ (deadline.remainingAt beforeRelease).nanos + timeout.unit.nanoseconds)
      "credential acquisition or capacity waiting restarted the budget"
    expect (first.metadata.get? "authorization" == some entry.exposeValue)
      "typed downstream call did not select its own credentials"

    -- A shorter local duration also starts before the capacity wait.
    let holder ← check (← (Client.start client method.path).block)
    let options : Client.CallOptions := { timeout := some "2S" }
    let raw ← Async.toIO <| Client.call client method.path .empty (options.propagating inbound)
    waitForCapacity client
    IO.sleep 100
    holder.cancel.block
    discard <| holder.finish.block
    discard <| check (← raw.block)
    expectNoWaiters parent
    let some second := (← observed.get)[1]? | throw (IO.userError "missing raw request")
    let some timeout := second.timeout | throw (IO.userError "missing raw budget")
    expect (timeout.toNanoseconds < 1_950_000_000) "local relative budget restarted after waiting"
    expect ((second.metadata.get? "authorization").isNone) "raw propagation forwarded credentials"
    for _ in [:32] do
      discard <| check (← (Client.call client method.path .empty { scope := inbound.downstream }).block)
      expectNoWaiters parent

    -- The provider can suspend on its own wait without needing an inbound
    -- server scheduler to fire a cancellation token at the absolute deadline.
    let blocked ← Grpc.Internal.OneShot.new (α := Unit)
    let attempted ← IO.mkRef false
    let credentials := CallCredentials.ofAsyncProvider fun scope => do
      attempted.set true
      discard <| scope.awaitSelector blocked.selector
      return #[entry]
    let providerScope := inbound.downstream.narrowDeadline
      (some ((← MonoInstantNs.now).add (.ofMilliseconds 200)))
    let expired ← (UnaryCall.unaryScoped client { endpoint, credentials }
      providerScope method codec codec .empty).block
    let .error .localDeadlineExceeded := expired
      | throw (IO.userError "credential wait lost the local deadline")
    expect ((← attempted.get) && (← blocked.registeredWaiters) == 0)
      "deadline did not withdraw the suspended credential waiter"
    expectNoWaiters parent

    -- A stop while suspended in credentials prevents any stream admission.
    for reason in [Grpc.CancellationReason.deadline, .shutdown] do
      let owner ← Cancellation.create
      let blocked ← Grpc.Internal.OneShot.new (α := Unit)
      let ready ← Grpc.Internal.OneShot.new (α := Unit)
      let credentials := CallCredentials.ofAsyncProvider fun scope => do
        discard <| ready.resolve ()
        discard <| scope.awaitSelector blocked.selector
        return #[entry]
      let n := (← observed.get).size
      let task ← Async.toIO <| UnaryCall.unaryCancellable client { endpoint, credentials }
        (some owner.signal) method codec codec .empty
      observe ready "blocked credential provider"
      discard <| owner.cancelWith reason
      let .error actual ← task.block | throw (IO.userError "cancelled provider admitted a call")
      let expected : UnaryCall.Error := if reason == .deadline then .localDeadlineExceeded else .ownerCancelled
      expect (actual == expected && (← observed.get).size == n && (← blocked.registeredWaiters) == 0)
        "credential cancellation leaked a waiter or lost its reason"

/-- Read the real owner's waiter inventory while the proxy is still
running. A completed parent would hide a missed unregister. -/
private def inboundOwner (server : Server.Instance) : IO Cancellation := do
  let some connections := server.activeConnections | throw (IO.userError "unmanaged server")
  let some connection := (← connections.atomically get)[0]?
    | throw (IO.userError "no inbound connection")
  let some dispatch := (← connection.stateMutex.atomically get).activeDispatches[0]?
    | throw (IO.userError "no active proxy call")
  return dispatch.call.owner

private def testManagedSetupBudget : IO Unit := do
  let resolving ← Grpc.Internal.OneShot.new (α := Unit)
  let allowResolution ← Grpc.Internal.OneShot.new (α := Unit)
  let forwarded ← Grpc.Internal.OneShot.new (α := RequestContext)
  let received ← Grpc.Internal.OneShot.new (α := RequestContext)
  let finished ← Grpc.Internal.OneShot.new (α := Unit)
  let release ← IO.Promise.new (α := Unit)
  let backend : UnaryHandler := fun request => do
    discard <| received.resolve request.toRequestContext
    return { data := request.data }
  withServer backend fun server => do
    let dependencies := { ManagedChannel.Dependencies.production with
      resolve := fun endpoint => do
        discard <| resolving.resolve ()
        allowResolution.wait
        NameResolver.resolveAsync endpoint }
    let channel ← ManagedChannel.createWith dependencies { endpoint := ← endpointOf server }
    try
      let proxy : UnaryHandler := fun request => do
        let ctx := request.toRequestContext
        discard <| forwarded.resolve ctx
        let options : ManagedChannel.InvocationOptions := { scope := ctx.downstream }
        let data ← GrpcM.ofAsyncExcept do
          let result ← channel.unaryAsync method codec codec request.data options
          return result.mapError CallError.toStatus
        -- Reuse the connection through a compound scope. Both RPCs use
        -- the still-live inbound deadline and observation capability.
        let data ← GrpcM.ofAsyncExcept do
          let result ← channel.withGenerationWithFirstPolicyAsync options fun generation =>
            generation.invokeAsync method codec codec data options
          return result.mapError CallError.toStatus
        discard <| finished.resolve ()
        GrpcM.awaitPromise release
        return { data }
      withEndpoint proxy fun inbound upstream => do
        let payload := "through two hops".toUTF8
        let task ← Async.toIO <| Client.call upstream method.path payload {
          timeout := some "5S"
          metadata := _root_.Http2.Headers.empty.insert "authorization" "private" }
        try
          observe resolving "suspended managed resolver"
          let ctx ← observe forwarded "inbound scope"
          let parent ← inboundOwner inbound
          expect (← parent.signal.same ctx.cancellation) "wrong call owner under observation"
          expect ((← Cancellation.TestSupport.registeredWaiters parent) == 1)
            "managed setup did not register one cancellation observer"
          let some limit := ctx.deadline | throw (IO.userError "missing inbound deadline")
          IO.sleep 80
          let beforeRelease ← MonoInstantNs.now
          discard <| allowResolution.resolve ()
          let child ← observe received "backend request"
          let some timeout := child.timeout | throw (IO.userError "missing managed timeout")
          expect (timeout.toNanoseconds ≤
              (limit.remainingAt beforeRelease).nanos + timeout.unit.nanoseconds)
            "managed resolution restarted the inbound budget"
          expect ((child.metadata.get? "authorization").isNone)
            "managed call forwarded inbound authorization"
          observe finished "both managed results"
          expect (!(← parent.isCancelled)) "proxy completed before the waiter check"
          expectNoWaiters parent
        finally
          discard <| allowResolution.resolve ()
          release.resolve ()
        let (_, reply) ← check (← task.block)
        expect (reply == payload) "two-hop managed echo corrupted the response"
    finally
      discard <| allowResolution.resolve ()
      release.resolve ()
      check (← channel.closeAsync.block)

/-- Stopping during a managed credential refresh wakes its private signal
with the actual reason, joins the monitor and never opens a stream. -/
private def testManagedCredentialCancellation : IO Unit := do
  let admissions ← IO.mkRef 0
  let backend : UnaryHandler := fun request => do
    admissions.modify (· + 1)
    return { data := request.data }
  withServer backend fun server => do
    let endpoint ← endpointOf server
    for reason in [Grpc.CancellationReason.peerReset, .shutdown, .deadline] do
      let parent ← Cancellation.create
      let limit := (← MonoInstantNs.now).add (.ofMilliseconds 5000)
      let scope : CallScope := { deadline := some limit, cancellation := some parent.signal }
      let entered ← Grpc.Internal.OneShot.new (α := CallScope)
      let resume ← Grpc.Internal.OneShot.new (α := Unit)
      let stopped ← Grpc.Internal.OneShot.new (α := Grpc.CancellationReason)
      let credentials := CallCredentials.ofAsyncProvider fun context => do
        discard <| entered.resolve context
        if let .error observed ← context.awaitSelector resume.selector then
          discard <| stopped.resolve observed
        return #[]
      let channel ← ManagedChannel.create { endpoint, credentials }
      try
        let call ← Async.toIO <| channel.unaryAsync method codec codec .empty { scope }
        let provider ← observe entered "managed credential refresh"
        expect (provider.deadline == some limit) "managed credentials restarted the deadline"
        waitFor (do return (← resume.registeredWaiters) == 1) "suspended managed credentials"
        discard <| parent.cancelWith reason
        expect ((← observe stopped "credential cancellation") == reason)
          "managed credential cancellation changed the inherited reason"
        let .error error ← call.block | throw (IO.userError "cancelled credentials admitted an RPC")
        expect (error.toStatus.code == reason.toStatus.code &&
            (← resume.registeredWaiters) == 0 && (← admissions.get) == 0)
          "cancelled credential provider leaked a waiter, changed status or opened a stream"
        expectNoWaiters parent
      finally
        parent.cancel
        discard <| resume.resolve ()
        check (← channel.closeAsync.block)

def run : IO Unit := do
  testAdmissionBudget
  testManagedCredentialCancellation
  testManagedSetupBudget
  for managed in [false, true] do
    for reason in [Grpc.CancellationReason.peerReset, .shutdown, .deadline] do
      testTwoHops managed reason
  IO.println "downstream deadline, credentials, cancellation and waiter retirement ok"

end DownstreamPropagationTest

public def main : IO Unit := DownstreamPropagationTest.run
