import Grpc

open Grpc

namespace Test.CancellationParking

private def expect (condition : Bool) (message : String) : IO Unit := do
  unless condition do throw (IO.userError message)

private def expectEq [BEq α] (actual expected : α) (message : String) : IO Unit := do
  expect (actual == expected) message

private def expectOk [Repr ε] (result : Except ε α) (description : String) : IO α := do
  match result with
  | .ok value => pure value
  | .error error =>
      throw (IO.userError s!"{description}: {(repr error).pretty}")

/- Timing is only a watchdog around causally ordered Promise/task joins. No
assertion below depends on elapsed time. -/
private def watchdogMilliseconds : Nat := 5000

private partial def awaitTaskResultWithin (task : Task α) (remaining : Nat) :
    IO (Option α) := do
  if ← IO.hasFinished task then
    pure (some task.get)
  else if remaining == 0 then
    pure none
  else
    IO.sleep 1
    awaitTaskResultWithin task (remaining - 1)

private def awaitTaskResult (task : Task α) (description : String) : IO α := do
  match ← awaitTaskResultWithin task watchdogMilliseconds with
  | some result => pure result
  | none =>
      IO.cancel task
      throw (IO.userError s!"{description}: watchdog expired")

private def settleTask (task : Task α) : IO Unit := do
  match ← awaitTaskResultWithin task watchdogMilliseconds with
  | some _ => pure ()
  | none => IO.cancel task

private def awaitPromise (promise : IO.Promise α) (description : String) : IO α := do
  let some value ← awaitTaskResult promise.result? description
    | throw (IO.userError s!"{description}: promise was dropped")
  return value

private partial def awaitCondition (description : String) (remaining : Nat)
    (condition : IO Bool) : IO Unit := do
  if ← condition then
    pure ()
  else if remaining == 0 then
    throw (IO.userError s!"{description}: watchdog expired")
  else
    IO.sleep 1
    awaitCondition description (remaining - 1) condition

private def awaitProcess
    (task : Task (Except IO.Error (Except Grpc.Http2.Connection.ProcessError Unit)))
    (description : String) : IO Unit := do
  match ← awaitTaskResult task description with
  | .error error => throw error
  | .ok result => discard <| expectOk result description

private def service : String := "lean.test.CancellationParking"

private def methodNamed (method : String) : MethodName :=
  { service, method }

private def requestMetadata (method : MethodName) : _root_.Http2.Headers :=
  _root_.Http2.Headers.empty
    |>.insert ":method" "POST"
    |>.insert ":scheme" "http"
    |>.insert ":authority" "localhost"
    |>.insert ":path" method.path
    |>.insert "content-type" "application/grpc"
    |>.insert "te" "trailers"

private structure EncodedRequest where
  wire : ByteArray
  hpack : _root_.Http2.Hpack.State

private def frameWire (frameType : _root_.Http2.FrameType) (flags : UInt8)
    (streamId : Nat) (payload : ByteArray) : IO ByteArray := do
  let frame : _root_.Http2.Frame := {
    header := {
      length := payload.size
      frameType
      flags
      streamId
    }
    payload
  }
  expectOk (_root_.Http2.Frame.encode frame) "encode HTTP/2 test frame"

private def requestWire (hpack : _root_.Http2.Hpack.State) (streamId : Nat)
    (method : MethodName) (payload : ByteArray) : IO EncodedRequest := do
  let encoded ← expectOk
    (_root_.Http2.Hpack.encodeHeaderBlock hpack (requestMetadata method))
    "encode request header block"
  let headers ← frameWire .headers _root_.Http2.FrameFlag.endHeaders streamId encoded.1
  let message ← expectOk (Message.encode { data := payload })
    "encode gRPC request message"
  let data ← frameWire .data _root_.Http2.FrameFlag.endStream streamId message
  pure { wire := headers.append data, hpack := encoded.2 }

private def resetWire (streamId : Nat) : IO ByteArray := do
  let frame ← expectOk (_root_.Http2.RstStream.frame streamId .cancel)
    "construct peer RST_STREAM"
  expectOk (_root_.Http2.Frame.encode frame) "encode peer RST_STREAM"

private structure ConnectionHarness where
  state : Std.Mutex Grpc.Http2.Connection.State
  emitted : IO.Ref (Array _root_.Http2.Frame)

private def ConnectionHarness.new : IO ConnectionHarness := do
  let initial := Grpc.Http2.Connection.initialState
  let state ← Std.Mutex.new {
    initial with
    protocol := {
      initial.protocol with
      prefaceReceived := true
      receivedSettings := true
    }
  }
  let emitted ← IO.mkRef (#[] : Array _root_.Http2.Frame)
  pure { state, emitted }

private def ConnectionHarness.emit (harness : ConnectionHarness)
    (frames : Array _root_.Http2.Frame) : IO Unit :=
  harness.emitted.modify fun emitted => emitted.append frames

private def ConnectionHarness.process (harness : ConnectionHarness)
    (registry : Registry) (wire : ByteArray) :
    IO (Except Grpc.Http2.Connection.ProcessError Unit) :=
  Std.Async.Async.block <|
    Grpc.Http2.Connection.processBytesSharedWithOwned
      registry harness.state wire harness.emit

private def streamIsActive (harness : ConnectionHarness) (streamId : Nat) : IO Bool :=
  harness.state.atomically do
    let state ← get
    pure (state.activeDispatches.any fun dispatch => dispatch.streamId == streamId)

private def expectResetCleanupEntered (harness : ConnectionHarness) : IO Unit := do
  awaitCondition "RST_STREAM did not detach the cancelled dispatch"
    watchdogMilliseconds do
      pure (!(← streamIsActive harness 1))

private def expectFastResponseEventually (harness : ConnectionHarness)
    (entered : IO.Promise Unit) : IO Unit := do
  awaitPromise entered "wait for the later stream handler"
  awaitCondition "the later stream dispatch did not retire"
    watchdogMilliseconds do
      pure (!(← streamIsActive harness 3))
  let emitted ← harness.emitted.get
  expect (emitted.any fun frame =>
    frame.header.streamId == 3 && frame.header.frameType == .data)
    "the later stream handler ran without emitting response DATA"
  expect (!(emitted.any fun frame =>
    frame.header.streamId == 3 && frame.header.frameType == .rstStream))
    "the later stream was reset instead of completing normally"

private def cancelHarness (harness : ConnectionHarness) : IO Unit := do
  try
    discard <| Std.Async.Async.block <|
      Grpc.Http2.Connection.cancelActiveSharedOwned harness.state
  catch _ =>
    pure ()

/-- The reader is free to admit later streams. The connection owner must
still keep the cancelled operation and wait for its exact retirement. -/
private def checkRetirement (harness : ConnectionHarness) (release : IO.Promise Unit) : IO Unit := do
  let state ← harness.state.atomically get
  let some retiring := state.retiringCalls[0]?
    | throw (IO.userError "reset dropped the exact cancelled task")
  expect (state.retiringCalls.size == 1 && state.retiringTasksStarted == 1 &&
      retiring.dispatch.streamId == 1) "unexpected retirement owner"
  expect (!(← IO.hasFinished retiring.task)) "retirement escaped a blocked handler"
  let joining ← Std.Async.Async.toIO (Grpc.Http2.Connection.cancelActiveSharedOwned harness.state)
  expect (!(← IO.hasFinished joining)) "connection cleanup skipped a retiring call"
  release.resolve ()
  let .ok final ← awaitTaskResult joining "join the retiring call"
    | throw (IO.userError "retirement join failed")
  expect (final.retiringCalls.isEmpty && final.activeDispatches.isEmpty &&
    (← IO.hasFinished retiring.dispatch.task) && (← IO.hasFinished retiring.task))
    "connection cleanup returned before the exact tasks"

private def testResetDuringUncooperativeHandler : IO Unit := do
  let slowMethod := methodNamed "SlowUnary"
  let fastMethod := methodNamed "FastAfterUnaryReset"
  let handlerEntered ← IO.Promise.new
  let observed ← IO.mkRef (none : Option CancellationSignal)
  let releaseHandler ← IO.Promise.new
  let fastEntered ← IO.Promise.new
  let registry ← IO.ofExcept <| Registry.empty.registerUnary slowMethod (fun request => do
      observed.set (some request.cancellation)
      handlerEntered.resolve ()
      GrpcM.awaitPromise releaseHandler
      pure { data := request.data, status := Status.ok })
  let registry ← IO.ofExcept <| registry.registerUnary fastMethod (fun request => do
      fastEntered.resolve ()
      pure { data := request.data, status := Status.ok })
  let harness ← ConnectionHarness.new
  let processingRef ← IO.mkRef
    (none : Option (Task (Except IO.Error
      (Except Grpc.Http2.Connection.ProcessError Unit))))
  try
    let slow ← requestWire {} 1 slowMethod "slow".toUTF8
    discard <| expectOk (← harness.process registry slow.wire)
      "publish the slow unary dispatch"
    awaitPromise handlerEntered "wait for the slow unary handler"

    let fast ← requestWire slow.hpack 3 fastMethod "fast".toUTF8
    let reset ← resetWire 1
    let processing ← IO.asTask (harness.process registry (reset.append fast.wire))
    processingRef.set (some processing)

    expectResetCleanupEntered harness
    let some signal ← observed.get | throw (IO.userError "handler context was not captured")
    awaitCondition "handler did not observe peer reset" watchdogMilliseconds do
      pure ((← signal.reason?) == some .peerReset)
    awaitProcess processing "later frames stalled behind a cancelled handler"
    expectFastResponseEventually harness fastEntered
    checkRetirement harness releaseHandler
    expect (!(← harness.emitted.get).any (·.header.streamId == 1))
      "a late unary result escaped the reset fence"
  finally
    releaseHandler.resolve ()
    if let some processing ← processingRef.get then settleTask processing
    cancelHarness harness

/-- The response cancel callback deliberately suspends. The later frame
must complete before the callback releases the blocked receive. -/
private def testResetDuringUncooperativeStreamCancel : IO Unit := do
  let streamMethod := methodNamed "SlowResponseStream"
  let fastMethod := methodNamed "FastAfterStreamReset"
  let recvEntered ← IO.Promise.new
  let releaseRecv ← IO.Promise.new
  let cancelEntered ← IO.Promise.new
  let releaseCancel ← IO.Promise.new
  let cancelCount ← IO.mkRef 0
  let fastEntered ← IO.Promise.new
  let registry ← IO.ofExcept <| Registry.empty.registerServerStreaming streamMethod (fun _ => do
      pure {
        messages := {
          recv? := do
            recvEntered.resolve ()
            GrpcM.awaitPromise releaseRecv
            pure none
          cancel := do
            cancelCount.modify fun count => count + 1
            cancelEntered.resolve ()
            GrpcM.awaitPromise releaseCancel
            releaseRecv.resolve ()
        }
        status := Status.ok
      })
  let registry ← IO.ofExcept <| registry.registerUnary fastMethod (fun request => do
      fastEntered.resolve ()
      pure { data := request.data, status := Status.ok })
  let harness ← ConnectionHarness.new
  let processingRef ← IO.mkRef
    (none : Option (Task (Except IO.Error
      (Except Grpc.Http2.Connection.ProcessError Unit))))
  try
    let slow ← requestWire {} 1 streamMethod "stream".toUTF8
    discard <| expectOk (← harness.process registry slow.wire)
      "publish the response-stream dispatch"
    awaitPromise recvEntered "wait for the response stream recv callback"

    let fast ← requestWire slow.hpack 3 fastMethod "fast".toUTF8
    let reset ← resetWire 1
    let processing ← IO.asTask (harness.process registry (reset.append fast.wire))
    processingRef.set (some processing)

    awaitPromise cancelEntered "wait for the response stream cancel callback"
    expectResetCleanupEntered harness
    expectEq (← cancelCount.get) 1
      "reset must take the response stream cancel callback exactly once"
    awaitProcess processing "later frames stalled behind stream cancellation"
    expectFastResponseEventually harness fastEntered
    checkRetirement harness releaseCancel
    expectEq (← cancelCount.get) 1
      "response stream cancellation ran more than once during retirement"
  finally
    releaseCancel.resolve ()
    releaseRecv.resolve ()
    if let some processing ← processingRef.get then settleTask processing
    cancelHarness harness

/-- A completed authorization must remain cancellable before the first DATA
frame. Closing this gap matters for authenticators that retain a signal. -/
private def testPendingBodySignal : IO Unit := do
  let method := methodNamed "PendingBody"
  for reason in [CancellationReason.peerReset, .disconnected, .shutdown] do
    let harness ← ConnectionHarness.new
    let observed ← IO.mkRef (none : Option CancellationSignal)
    let base ← IO.ofExcept <| Registry.empty.registerUnary method fun _ =>
      throw (Status.internal "handler entered before DATA")
    let registry := base.withRequestHeaderAuthorizer fun entry context => do
      observed.set (some context.cancellation)
      pure (.accept entry.handler)
    try
      let encoded ← expectOk (_root_.Http2.Hpack.encodeHeaderBlock {} (requestMetadata method))
        "encode pending request"
      let headers ← frameWire .headers _root_.Http2.FrameFlag.endHeaders 1 encoded.1
      discard <| expectOk (← harness.process registry headers) "authorize pending request"
      awaitCondition "authorization was not committed" watchdogMilliseconds do
        return (← harness.state.atomically get).streams.any (·.authorization.isSome)
      let some signal ← observed.get | throw (IO.userError "authorization did not run")
      expect (!(← signal.isCancelled)) "pending request was born cancelled"
      if reason == .peerReset then
        discard <| expectOk (← harness.process registry (← resetWire 1)) "reset pending request"
      else
        Grpc.Http2.Connection.signalCancelActiveShared harness.state reason
      expectEq (← signal.reason?) (some reason) "lost cancellation while awaiting DATA"
    finally
      cancelHarness harness

/-- Both the handler and a suspended response receive can withdraw on reset.
No release from the test is needed to make either task finish. -/
private def testCooperativeReset (streaming : Bool) : IO Unit := do
  let slow := methodNamed "Cooperative"
  let fast := methodNamed "Next"
  let started ← IO.Promise.new
  let never ← IO.Promise.new (α := ByteArray)
  let observed ← IO.Promise.new
  let cancelled ← IO.mkRef 0
  let withdrawn ← IO.mkRef 0
  let next ← IO.Promise.new
  let registry ← if streaming then
      IO.ofExcept <| Registry.empty.registerServerStreaming slow fun request => do
        let ctx := request.toRequestContext
        return { messages := {
          recv? := do
            started.resolve ()
            try
              return some (← ctx.awaitPromise never (withdrawn.modify (· + 1)))
            catch status =>
              observed.resolve (← ctx.cancellation.reason?)
              throw status
          cancel := do cancelled.modify (· + 1) } }
    else
      IO.ofExcept <| Registry.empty.registerUnary slow fun request => do
        started.resolve ()
        let reason ← GrpcM.ofAsync request.cancellation.wait
        observed.resolve (some reason)
        throw reason.toStatus
  let registry ← IO.ofExcept <| registry.registerUnary fast fun request => do
    next.resolve ()
    return { data := request.data }
  let harness ← ConnectionHarness.new
  try
    let first ← requestWire {} 1 slow .empty
    discard <| expectOk (← harness.process registry first.wire) "start cooperative request"
    awaitPromise started "cooperative wait did not start"
    let some active := (← harness.state.atomically get).activeDispatches[0]?
      | throw (IO.userError "cooperative owner missing")
    let later ← requestWire first.hpack 3 fast "fast".toUTF8
    discard <| expectOk (← harness.process registry ((← resetWire 1) ++ later.wire)) "reset"
    expectEq (← awaitPromise observed "cooperative cancellation") (some .peerReset)
      "cooperative wait lost the peer reason"
    expectFastResponseEventually harness next
    awaitCondition "cooperative call did not retire" watchdogMilliseconds do
      return (← harness.state.atomically get).callOwnerCount == 0
    expect (← IO.hasFinished active.task) "retirement lost the exact cooperative task"
    expect (!(← never.isResolved)) "the shared promise was resolved by cancellation"
    expectEq (← cancelled.get) (if streaming then 1 else 0) "stream cancel count"
    expectEq (← withdrawn.get) (if streaming then 1 else 0) "promise withdrawal count"
  finally
    cancelHarness harness

private def testOwnerLimit : IO Unit := do
  let method := methodNamed "Limited"
  let harness ← ConnectionHarness.new
  harness.state.atomically do modify fun state => { state with maxCallOwners := 2 }
  let release ← IO.Promise.new
  let entered ← IO.mkRef 0
  let authorized ← IO.mkRef 0
  let base ← IO.ofExcept <| Registry.empty.registerUnary method fun request => do
    entered.modify (· + 1)
    GrpcM.awaitPromise release
    return { data := request.data }
  let registry := base.withRequestHeaderAuthorizer fun entry _ => do
    authorized.modify (· + 1)
    return .accept entry.handler
  -- A pure rejection would emit trailers if the policy ran at capacity.
  let purePolicy := base.withPureRequestHeaderAuthorizer fun _ _ =>
    .reject (Status.invalidArgument "must not run")
  let process (reg : Registry) (wire : ByteArray) := do
    discard <| expectOk (← harness.process reg wire) "owner limit request"
  let refused (id : Nat) : IO Unit := do
    let frames := (← harness.emitted.get).filter (·.header.streamId == id)
    expectEq (frames.map (·.header.frameType)) #[.rstStream] "expected one stream-local refusal"
    expectEq (← expectOk (_root_.Http2.RstStream.decode frames[0]!) "decode refusal")
      .refusedStream "wrong owner-limit error"
  let mut hpack := ({} : _root_.Http2.Hpack.State)
  try
    for i in [:2] do
      let id := 2 * i + 1
      let req ← requestWire hpack id method .empty
      hpack := req.hpack
      process registry req.wire
      awaitCondition "blocked call never entered" watchdogMilliseconds do
        return (← entered.get) == i + 1
      if i == 1 then
        let mixed ← requestWire hpack 5 method .empty
        hpack := mixed.hpack
        process registry mixed.wire
        refused 5
      process registry (← resetWire id)
      let snapshot ← harness.state.atomically get
      expect (snapshot.retiringCalls.size == i + 1 && snapshot.callOwnerCount == i + 1)
        "reset lost an owner or double-counted the transfer"
    let saturated ← harness.state.atomically get
    for i in [:8] do
      let id := 7 + 2 * i
      let req ← requestWire hpack id method .empty
      hpack := req.hpack
      process (if i % 2 == 0 then registry else purePolicy) req.wire
      refused id
    let full ← harness.state.atomically get
    expect (full.callOwnerCount == 2 && full.startingCalls == 0 && full.callTasksStarted == 2 &&
        full.retiringTasksStarted == 2 && full.streams.isEmpty && !full.closing)
      "refusal changed ownership or staged a request"
    expect ((← entered.get) == 2 && (← authorized.get) == 2)
      "refusal ran an authorizer or handler"
    for owner in saturated.retiringCalls do
      expect (!(← IO.hasFinished owner.task) && !(← IO.hasFinished owner.dispatch.task))
        "saturation released a still-running call"
    release.resolve ()
    awaitCondition "release did not restore admission capacity" watchdogMilliseconds do
      return (← harness.state.atomically get).callOwnerCount == 0
    for owner in saturated.retiringCalls do
      discard <| awaitTaskResult owner.task "join saturated cleanup"
      expect (← IO.hasFinished owner.dispatch.task) "cleanup lost its exact task"
    let retry ← requestWire hpack 23 method "retry".toUTF8
    process registry retry.wire
    awaitCondition "same connection did not accept a new request" watchdogMilliseconds do
      return (← entered.get) == 3 && (← harness.state.atomically get).callOwnerCount == 0
    expect ((← authorized.get) == 3 && (← harness.emitted.get).any
        (fun f => f.header.streamId == 23 && f.header.frameType == .data))
      "capacity was not restored"
  finally
    release.resolve ()
    cancelHarness harness

/-- Force shutdown after the peer has already transferred the call out of
the active set. The finite wait must report the still-owned operation. -/
private def testForcedShutdownDuringRetirement : IO Unit := do
  let method := methodNamed "Retiring"
  let entered ← IO.Promise.new
  let release ← IO.Promise.new
  let reg ← IO.ofExcept <| Registry.empty.registerUnary method fun request => do
    entered.resolve ()
    GrpcM.awaitPromise release
    return { data := request.data }
  let server ← Server.serve reg { address := Server.loopback 0, maxCallOwners := some 1 }
  let connection ← Client.connect { address := server.localAddress }
  let some connections := server.activeConnections | throw (IO.userError "missing connections")
  let some owners := server.connectionTasks | throw (IO.userError "missing owners")
  try
    let call ← expectOk (← (Client.start connection method.path).block) "open slow call"
    discard <| expectOk (← (call.send .empty).block) "send slow request"
    discard <| expectOk (← call.closeSend.block) "finish slow request"
    awaitPromise entered "slow handler entry"
    let some active := (← connections.atomically get)[0]? | throw (IO.userError "no connection")
    call.cancel.block
    awaitCondition "server did not observe peer reset" watchdogMilliseconds do
      return (← active.stateMutex.atomically get).retiringCalls.size == 1
    let held ← active.stateMutex.atomically get
    expectEq held.maxCallOwners 1 "configured owner limit did not reach the transport"
    let some retiring := held.retiringCalls[0]? | throw (IO.userError "lost retiring task")
    Server.shutdown server
    let waiting ← IO.asTask (Server.wait server (some 0))
    let .error err ← awaitTaskResult waiting "finite shutdown failed to return"
      | throw (IO.userError "finite wait lost a retiring owner")
    expect ((toString err).contains "connection owner did not retire") s!"wrong failure: {err}"
    expect ((← connections.atomically get).size == 1 && (← owners.atomically get).size == 1 &&
        (← active.stateMutex.atomically get).callOwnerCount == 1 &&
        !(← IO.hasFinished retiring.task) && !(← IO.hasFinished retiring.dispatch.task))
      "finite shutdown detached the retiring owner"
    release.resolve ()
    Server.wait server (some 0)
    expect ((← connections.atomically get).isEmpty && (← owners.atomically get).isEmpty &&
        (← active.stateMutex.atomically get).callOwnerCount == 0 &&
        (← IO.hasFinished retiring.task) && (← IO.hasFinished retiring.dispatch.task))
      "released owner did not retire deterministically"
  finally
    release.resolve ()
    Server.shutdown server
    (Client.close connection).block
    Server.wait server (some 0)

def run : IO Unit := do
  testOwnerLimit
  testCooperativeReset false
  testCooperativeReset true
  testForcedShutdownDuringRetirement
  testPendingBodySignal
  testResetDuringUncooperativeHandler
  IO.println "RST_STREAM allows later frames while retaining the cancelled handler"
  testResetDuringUncooperativeStreamCancel
  IO.println "RST_STREAM allows later frames while retaining the stream cancellation callback"

end Test.CancellationParking

def main : IO Unit :=
  Test.CancellationParking.run
