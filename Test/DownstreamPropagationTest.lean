import Grpc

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

private def withEndpoint (handler : UnaryHandler)
    (body : Server.Instance → Client.Connection → IO Unit) : IO Unit := do
  let registry ← check <| Registry.empty.registerUnary method handler
  let server ← Server.serve registry {
    address := Server.loopback 0, maxConcurrentStreams := some 1 }
  try
    let client ← Client.connect { address := server.localAddress }
    try body server client finally (Client.close client).block
  finally
    Server.shutdown server
    Server.wait server (some 0)

private def codec (bytes : ByteArray) : Except Unit ByteArray := .ok bytes

/-- The outer caller acts as a raw peer for the deadline case. Only the
server owns that timer, so a client-side reset cannot mask its reason. -/
private def testTwoHops (reason : Grpc.CancellationReason) : IO Unit := do
  let reached ← Grpc.Internal.OneShot.new (α := RequestContext)
  let downstreamStopped ← Grpc.Internal.OneShot.new (α := Grpc.CancellationReason)
  let forwarded ← Grpc.Internal.OneShot.new (α := Code × Grpc.CancellationReason)
  let backend : UnaryHandler := fun request => do
    discard <| reached.resolve request.toRequestContext
    let observed ← GrpcM.ofAsync request.cancellation.wait
    discard <| downstreamStopped.resolve observed
    throw observed.toStatus
  withEndpoint backend fun _ downstream => do
    let proxy : UnaryHandler := fun request => do
      let outgoing : Client.CallOptions := {
        metadata := _root_.Http2.Headers.empty.insert "x-outgoing" "chosen" }
      let result ← GrpcM.ofAsync <| Client.call downstream method.path request.data
        (outgoing.propagating request.toRequestContext)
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
        expect (ctx.timeout.isNone && ctx.deadline.isNone) "unbounded request acquired a deadline"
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
      expect (← downstream.state.atomically do return (← get).calls.isEmpty)
        "downstream cancellation did not finish its exact stream"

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
    let .v4 address := server.localAddress | throw (IO.userError "expected loopback IPv4")
    let endpoint ← check <| Endpoint.parse s!"http://127.0.0.1:{address.port}"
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

def run : IO Unit := do
  testAdmissionBudget
  for reason in [Grpc.CancellationReason.peerReset, .shutdown, .deadline] do testTwoHops reason
  IO.println "downstream deadline, credentials, cancellation and waiter retirement ok"

end DownstreamPropagationTest

def main : IO Unit := DownstreamPropagationTest.run
