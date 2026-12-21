module

import Std.Async.TCP
import Std.Sync.Barrier

import Grpc
import all Grpc.Client

open Grpc
open Std.Async

def expect (cond : Bool) (msg : String) : IO Unit := do
  if cond then pure () else throw (IO.userError msg)

def expectEq [BEq α] (actual expected : α) (msg : String) : IO Unit := do
  expect (actual == expected) msg

def expectStatusCode
    (result : Except Status α) (expected : Code) (msg : String) : IO Unit := do
  match result with
  | .ok _ => throw (IO.userError s!"{msg}: unexpectedly succeeded")
  | .error status =>
      expectEq status.code expected
        s!"{msg}: got {repr status.code}, expected {repr expected}, {status.messageD}"

def echoMethod : MethodName :=
  { service := "lean.example.proto.NoteService", method := "Echo" }

def failMethod : MethodName :=
  { service := "lean.example.proto.NoteService", method := "Fail" }

def bigMethod : MethodName :=
  { service := "lean.example.proto.NoteService", method := "Big" }

def repeatByte (count : Nat) (value : UInt8) : ByteArray :=
  ByteArray.mk (Array.replicate count value)

private def compressedResponseBody (sizes : Array Nat) : IO ByteArray := do
  let mut body := ByteArray.empty
  for size in sizes do
    let message := Message.gzipped (repeatByte size 0)
    expectEq message.compressed CompressionFlag.compressed
      "decoded-response bound fixture did not use gzip"
    let encoded ← match Message.encode message with
      | .ok encoded => pure encoded
      | .error status => throw (IO.userError status.messageD)
    body := body.append encoded
  pure body

/-- Compressed wire credit cannot expand into an unbounded queued response.
The exact normalized-window boundary is admitted and one production queue pop
releases its exact accounting entry; one additional decoded byte fails the RPC
with RESOURCE_EXHAUSTED and selects ENHANCE_YOUR_CALM for its stream reset. -/
private def testRetainedDecodedResponseBound : IO Unit := do
  let maxReceiveMessageSize := 4096
  let limit := Client.TestSupport.retainedDecodedResponseLimitForTest
    maxReceiveMessageSize
  let exactSizes : Array Nat := (Array.replicate 16 4096).push 4016
  let exactBody ← compressedResponseBody exactSizes
  expect (exactBody.size < limit)
    "exact-boundary gzip fixture did not compress below the decoded limit"
  let exact ← match Client.TestSupport.processResponseDataForTest
      maxReceiveMessageSize true exactBody with
    | .ok observation => pure observation
    | .error status =>
        throw (IO.userError s!"exact decoded response boundary failed: {status.messageD}")
  expectEq exact.messageCount exactSizes.size
    "exact decoded response boundary lost messages"
  expectEq exact.retainedDecodedBytes limit
    "exact decoded response boundary was not admitted"
  expectEq exact.retainedAfterOneReceive (limit - (Message.prefixLength + 4096))
    "receiving one response did not release its decoded-memory budget"

  let overSizes : Array Nat := (Array.replicate 16 4096).push 4017
  let overBody ← compressedResponseBody overSizes
  expect (overBody.size < limit)
    "over-limit gzip fixture did not demonstrate compressed-wire expansion"
  match Client.TestSupport.processResponseDataForTest
      maxReceiveMessageSize true overBody with
  | .ok _ => throw (IO.userError "over-limit decoded response queue was admitted")
  | .error status => do
      expectEq status.code Code.resourceExhausted
        "decoded response queue overflow used the wrong gRPC status"
      expectEq (Client.TestSupport.responseDataFailureResetCodeForTest status)
        _root_.Http2.ErrorCode.enhanceYourCalm
        "decoded response queue overflow used the wrong HTTP/2 reset code"

def testRegistry : Except DuplicateMethod Registry := do
  let registry ← Registry.empty.registerUnary echoMethod (fun request => do
        pure {
          metadata := _root_.Http2.Headers.empty.insert "handled-by" "lean-http2",
          data := request.data,
          status := Status.ok
        })
  let registry ← registry.registerUnary failMethod (fun _ => do
        throw (Status.invalidArgument "nope"))
  registry.registerUnary bigMethod (fun _ => do
        pure { metadata := _root_.Http2.Headers.empty, data := repeatByte 200000 7, status := Status.ok })

partial def waitUntil (description : String) (remainingMilliseconds : Nat)
    (condition : IO Bool) : IO Unit := do
  if ← condition then
    pure ()
  else if remainingMilliseconds == 0 then
    throw (IO.userError s!"{description}: watchdog expired")
  else
    IO.sleep 1
    waitUntil description (remainingMilliseconds - 1) condition

def connectRawPeer : IO (Client.Connection × Std.Async.TCP.Socket.Client) := do
  let listener ← Std.Async.TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 8
  let address ← listener.getSockName
  let acceptTask ← Std.Async.Async.toIO listener.accept
  let connection ← Client.connect { address := address }
  let peer ← Std.Async.Async.block (Std.Async.Async.ofAsyncTask acceptTask)
  let some preface ← (peer.recv? 4096).block
    | throw (IO.userError "raw peer closed before receiving the client preface")
  expect (!preface.isEmpty) "client emitted an empty HTTP/2 preface"
  pure (connection, peer)

private def hasConnectionWaiter (connection : Client.Connection) : IO Bool :=
  connection.wakeup.state.atomically do
    pure (!(← get).consumers.toArray.isEmpty)

private def setPeerLimit (peer : TCP.Socket.Client) (connection : Client.Connection)
    (limit : Nat) : IO Unit := do
  let .ok settings := _root_.Http2.Settings.frame #[{ id := .maxConcurrentStreams, value := limit }]
    | throw (IO.userError "invalid stream limit")
  let .ok bytes := _root_.Http2.Frame.encode settings
    | throw (IO.userError "could not encode stream limit")
  (peer.send bytes).block
  waitUntil "client did not apply peer stream limit" 2000 do
    connection.state.atomically do
      pure ((← get).protocol.peerSettings.maxConcurrentStreams == some limit)

private def readRequestFrames (peer : TCP.Socket.Client) : IO (Array _root_.Http2.Frame) := do
  let mut wire := ByteArray.empty
  while true do
    let some chunk ← (peer.recv? 4096).block | break
    wire := wire.append chunk
  let preface := _root_.Http2.connectionPreface
  expectEq (wire.extract 0 preface.size) preface "missing HTTP/2 connection preface"
  let .ok frames := _root_.Http2.Frame.decodeAll (wire.extract preface.size wire.size)
    | throw (IO.userError "invalid HTTP/2 request frames")
  return frames

private def readHeaderStreams (peer : TCP.Socket.Client) : IO (Array Nat) := do
  pure <| (← readRequestFrames peer).filterMap fun frame =>
    if frame.header.frameType == .headers then some frame.header.streamId else none

private def connectManagedPeer :
    IO (ManagedChannel Client.Connection × Client.Connection × TCP.Socket.Client) := do
  let listener ← TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 1
  let .v4 address ← listener.getSockName | throw (IO.userError "expected IPv4")
  let .ok endpoint := Endpoint.parse s!"http://127.0.0.1:{address.port}"
    | throw (IO.userError "invalid loopback endpoint")
  let accepted ← Async.toIO listener.accept
  let shared ← ManagedChannel.create { endpoint }
  let .ok connection ← shared.unaryWith fun connection _ => pure (.ok connection)
    | throw (IO.userError "could not initialize managed channel")
  let peer ← Async.block (Async.ofAsyncTask accepted)
  pure (shared, connection, peer)

/-- No admission failure may advance HPACK or the stream ID, enqueue
request HEADERS or issue a reset for an uncommitted candidate. -/
private def testPreAdmissionScopes : IO Unit := do
  let (shared, connection, peer) ← connectManagedPeer
  try
    setPeerLimit peer connection 0
    let parent ← Cancellation.create
    let before ← connection.state.atomically get
    expectStatusCode (← (Client.start connection echoMethod.path
      { timeout := some "bad" }).block) .invalidArgument "invalid timeout"
    expectStatusCode (← (Client.start connection echoMethod.path
      { scope := { deadline := some ⟨0⟩ } }).block) .deadlineExceeded "spent scope"
    expectStatusCode (← (Client.start connection echoMethod.path {
      timeout := some "100m", scope := { cancellation := some parent.signal } }).block)
      .deadlineExceeded "local timeout while queued"
    expectEq (← Cancellation.TestSupport.registeredWaiters parent) 0
      "timed admission retained a parent waiter"
    let options : Client.CallOptions := { scope := { cancellation := some parent.signal } }
    let waiting ← Async.toIO (Client.start connection echoMethod.path options)
    waitUntil "scoped call did not wait for capacity" 2000 (hasConnectionWaiter connection)
    discard <| parent.cancelWith .shutdown
    waitUntil "shutdown did not interrupt admission" 2000 (IO.hasFinished waiting)
    expectStatusCode (← waiting.block) .cancelled "shutdown waiting for capacity"
    expectStatusCode (← (Client.start connection echoMethod.path options).block)
      .cancelled "already cancelled scope"
    expect (!(← hasConnectionWaiter connection)) "pre-admission failure retained a waiter"
    let after ← connection.state.atomically get
    expect (after.calls.isEmpty && after.protocol.streams.size == before.protocol.streams.size)
      "pre-admission stop committed an HTTP/2 stream"
    let .ok () ← shared.close | throw (IO.userError "pre-admission close failed")
    let frames ← readRequestFrames peer
    expect (frames.all (·.header.streamId == 0)) "pre-admission failure sent a stream frame"
  finally
    discard <| shared.close
    try peer.shutdown.block catch _ => pure ()

/-- Hold the sole slot open until both managed invocations have returned.
Releasing it must admit only the live waiter, with no deferred HEADERS from
the expired or cancelled calls. Check the bytes actually seen by the peer. -/
private def testManagedStreamAdmission : IO Unit := do
  let (shared, connection, peer) ← connectManagedPeer
  setPeerLimit peer connection 1
  let .ok holder ← (Client.start connection echoMethod.path).block
    | throw (IO.userError "could not occupy the only stream")
  let codec := fun bytes : ByteArray => (Except.ok bytes : Except Unit ByteArray)
  let token ← Cancellation.create
  let cancelled ← IO.asTask (shared.unaryWithCancellation token echoMethod
    codec codec ByteArray.empty) .dedicated
  waitUntil "call did not wait for stream capacity" 2000 (hasConnectionWaiter connection)
  token.cancel
  waitUntil "cancelled call remained blocked by peer limit" 2000 (IO.hasFinished cancelled)
  let .ok (.error .ownerCancelled) ← IO.wait cancelled
    | throw (IO.userError "wrong cancellation provenance during admission")
  expect (!(← hasConnectionWaiter connection)) "cancelled capacity waiter leaked"
  expectEq (← Cancellation.TestSupport.registeredWaiters token) 0
    "cancelled admission retained its owner token waiter"

  let some short := RpcDeadline.ofSeconds? 1 | throw (IO.userError "invalid deadline")
  let active ← Cancellation.create
  let expired ← IO.asTask (shared.unaryWithDeadlineAndCancellation short active
    echoMethod codec codec ByteArray.empty) .dedicated
  waitUntil "deadline call did not wait for capacity" 2000 (hasConnectionWaiter connection)
  waitUntil "expired call remained blocked by peer limit" 2500 (IO.hasFinished expired)
  let .ok (.error .localDeadlineExceeded) ← IO.wait expired
    | throw (IO.userError "wrong deadline provenance during admission")
  expect (!(← hasConnectionWaiter connection)) "expired capacity waiter leaked"
  expectEq (← Cancellation.TestSupport.registeredWaiters active) 0
    "expired admission retained a live owner token waiter"

  let next ← Async.toIO (Client.start connection echoMethod.path)
  waitUntil "live call did not wait for stream capacity" 2000 (hasConnectionWaiter connection)
  holder.cancel.block
  discard <| holder.finish.block
  waitUntil "stream release lost its notification" 2000 (IO.hasFinished next)
  let .ok live ← Async.block (Async.ofAsyncTask next)
    | throw (IO.userError "live stream admission failed")
  live.cancel.block
  discard <| live.finish.block
  let .ok () ← shared.close | throw (IO.userError "managed channel close failed")
  let read ← IO.asTask (readHeaderStreams peer)
  waitUntil "peer never received connection EOF" 2000 (IO.hasFinished read)
  let streams ← IO.ofExcept (← IO.wait read)
  expectEq streams #[1, 3] s!"unexpected request HEADERS on streams {streams}"

/-- Run admissions on separate connection locks so the two calls actually
contend on their shared tokens. Also race cancellation while both are parked. -/
private def testReversedAdmissionTokens : IO Unit := do
  let (left, peerL) ← connectRawPeer
  let (right, peerR) ← connectRawPeer
  let a ← Cancellation.create
  let b ← Cancellation.create
  let start (conn : Client.Connection) (first second : Cancellation) :
      IO (Except Client.StartError Client.Call) := do
    let deadline := (← MonoInstantNs.now).add (.ofMilliseconds 5000)
    (Client.startBefore conn echoMethod.path deadline (some first.signal)
      (fun timeout => { timeout }) (some second.signal)).block
  let barrier ← Std.Barrier.new 2
  let exercise := fun conn first second => do
    for _ in [:128] do
      discard <| barrier.wait
      let .ok call ← start conn first second
        | throw (IO.userError "reversed token pair failed admission")
      call.cancel.block
      discard <| call.finish.block
  let one ← IO.asTask (exercise left a b) .dedicated
  let two ← IO.asTask (exercise right b a) .dedicated
  for task in [one, two] do
    waitUntil "reversed token pair deadlocked" 5000 (IO.hasFinished task)
    IO.ofExcept (← IO.wait task)

  setPeerLimit peerL left 0
  setPeerLimit peerR right 0
  let duplicate ← Cancellation.create
  let dedup ← IO.asTask (start left duplicate duplicate) .dedicated
  waitUntil "duplicate signal was not deduplicated" 2000 do
    return (← hasConnectionWaiter left) &&
      (← Cancellation.TestSupport.registeredWaiters duplicate) == 1
  discard <| duplicate.cancelWith .deadline
  waitUntil "deadline did not interrupt admission" 2000 (IO.hasFinished dedup)
  let .ok (.error .deadlineExceeded) ← IO.wait dedup
    | throw (IO.userError "admission lost the propagated deadline reason")
  expect (!(← hasConnectionWaiter left)) "expired signal retained its capacity waiter"
  let one ← IO.asTask (start left a b) .dedicated
  let two ← IO.asTask (start right b a) .dedicated
  waitUntil "reversed token pairs did not register both waiters" 2000 do
    return (← Cancellation.TestSupport.registeredWaiters a) == 2 &&
      (← Cancellation.TestSupport.registeredWaiters b) == 2
  a.cancel
  for task in [one, two] do
    waitUntil "cancelling reversed token pair deadlocked" 2000 (IO.hasFinished task)
    match ← IO.wait task with
    | .ok (.error .cancelled) => pure ()
    | _ => throw (IO.userError "wrong cancellation result for reversed token pair")
  for token in [a, b] do
    expectEq (← Cancellation.TestSupport.registeredWaiters token) 0 "token retained a waiter"
  for (conn, peer) in [(left, peerL), (right, peerR)] do
    expect (!(← hasConnectionWaiter conn)) "connection retained a capacity waiter"
    (Client.close conn).block
    try peer.shutdown.block catch _ => pure ()

private def responseFrame (frameType : _root_.Http2.FrameType) (payload : ByteArray)
    (flags : UInt8 := 0) (streamId : Nat := 1) : IO ByteArray := do
  let .ok bytes := _root_.Http2.Frame.encode {
    header := { length := payload.size, streamId, frameType, flags }
    payload
  } | throw (IO.userError "response frame encoding failed")
  return bytes

private def headersFrame (headers : _root_.Http2.Headers) (last : Bool := false)
    (streamId : Nat := 1) : IO ByteArray := do
  let .ok (payload, _) := _root_.Http2.Hpack.encodeHeaderBlock {} headers
    | throw (IO.userError "response HPACK encoding failed")
  responseFrame .headers payload (_root_.Http2.FrameFlag.endHeaders |||
    (if last then _root_.Http2.FrameFlag.endStream else 0)) streamId

/-- Closing the oldest stream in the same chunk as its second unary message
prunes its HTTP/2 record before the client handles the DATA event. -/
private def testPrunedUnaryResponse : IO Unit := do
  let (connection, peer) ← connectRawPeer
  try
    setPeerLimit peer connection 2
    let .ok message := Message.encode { data := ByteArray.empty }
      | throw (IO.userError "could not encode empty response")
    let startUnary : IO Client.Call := do
      let .ok started ← (Client.startCall connection echoMethod.path {} (unaryResponse := true)).block
        | throw (IO.userError "could not start unary call")
      let call := started.call
      let .ok () ← (call.send ByteArray.empty).block
        | throw (IO.userError "could not send unary request")
      let .ok () ← call.closeSend.block
        | throw (IO.userError "could not half-close unary request")
      pure call
    let respond := fun (call : Client.Call) (body : ByteArray) => do
      let headers ← headersFrame Headers.responseHeaders (streamId := call.streamId)
      let data ← responseFrame .data body (streamId := call.streamId)
      let trailers ← headersFrame (Headers.trailers .ok) true call.streamId
      -- A single socket send need not arrive in one read.
      (Client.processInboundChunk connection (headers ++ data ++ trailers)).block
    let complete := fun (call : Client.Call) => do
      expect (← respond call message) s!"stream {call.streamId} killed the connection"
      let .ok (some response) ← call.recv?.block
        | throw (IO.userError s!"missing response on stream {call.streamId}")
      expect response.isEmpty "unexpected response payload"
      let .ok (status, _, _) ← call.finish.block
        | throw (IO.userError s!"stream {call.streamId} failed")
      expectEq status.code Code.ok "expected successful unary trailers"

    let first ← startUnary
    expectEq first.streamId 1 "expected stream 1"
    for _ in [:_root_.Http2.Connection.maximumClosedStreamRecords] do
      complete (← startUnary)
    let active ← startUnary
    let keepGoing ← respond first (message ++ message)
    let .error status ← first.finish.block
      | throw (IO.userError "two unary responses succeeded")
    expectEq status (.internal "expected exactly one response message, got 2")
      s!"wrong error on pruned stream: {status.messageD}"
    expect keepGoing "unary cardinality failure stopped the reader"
    let state ← connection.state.atomically get
    expect (_root_.Http2.Connection.stream? state.protocol first.streamId).isNone
      "stream 1 was not pruned"
    complete active
    complete (← startUnary)
  finally
    (Client.close connection).block
    try peer.shutdown.block catch _ => pure ()

/-- Apply both possible write observations to a real trailers-only record.
The OK case witnesses that the pinned transition can actually commit. -/
private def testProvisionalCancellation : IO Unit := do
  for code in ["0", "7", "bad"] do
    let (connection, peer) ← connectRawPeer
    try
      setPeerLimit peer connection 1
      let .ok call ← (Client.start connection echoMethod.path).block
        | throw (IO.userError "could not start cancellation test")
      let headers := Headers.responseHeaders.insert "grpc-status" code
      (peer.send (← headersFrame headers true)).block
      waitUntil "missing trailers-only record" 2000 do
        connection.state.atomically do pure ((← get).calls.any (·.trailers.isSome))
      let some record := (← connection.state.atomically get).calls[0]?
        | throw (IO.userError "trailers-only call was retired prematurely")
      for (includePending, pending) in [(false, false), (true, false), (false, true)] do
        expect (Client.Call.cancelActiveRecord? record includePending pending).isNone
          "trailers cleared without both cancellation permission and a pending write"
      let result := Client.Call.cancelActiveRecord? record true true
      if code == "0" then
        let some cancelled := result | throw (IO.userError "pending OK prevented cancellation")
        expect (cancelled.streamId == call.streamId && cancelled.trailers.isNone &&
          cancelled.failure == some (Status.cancelled "call cancelled locally"))
          "provisional OK was not replaced by local cancellation"
      else
        expect result.isNone "cancellation masked an authoritative peer outcome"
        expect (!(← call.cancelIfActive.block)) "live cancellation masked a peer failure"
      discard <| call.finish.block
    finally
      (Client.close connection).block
      try peer.shutdown.block catch _ => pure ()

/-- Wait for the exact subscription so a test can distinguish a spurious
wakeup from a receiver which woke and immediately registered again. -/
private def responseSubscription (connection : Client.Connection) (streamId : Nat)
    (terminalOnly := false) : IO (Task (Option Unit)) := do
  let observe : IO (Option (IO.Promise Unit)) := connection.state.atomically do
    let some record := Client.findCall? (← get).calls streamId | return none
    return if terminalOnly then record.terminalReady else record.responseReady
  waitUntil s!"no pending response wait on stream {streamId}" 2000 do
    let some event ← observe | return false
    return !(← event.isResolved)
  let some event ← observe | throw (IO.userError "lost response wait")
  return event.result?

/-- Three calls share a parent. One read completes the last two. Neither
response should wake the first, which must still observe DATA and then
cancellation while awaiting trailers. Check the actual request bytes too. -/
private def testStreamLocalResponses : IO Unit := do
  let (shared, connection, peer) ← connectManagedPeer
  let parent ← Cancellation.create
  try
    setPeerLimit peer connection 3
    let payload := "payload".toUTF8
    let .ok message := Message.encode { data := payload }
      | throw (IO.userError "could not encode test message")
    let options : Client.CallOptions := {
      timeout := some "10S", scope := { cancellation := some parent.signal } }
    let start := Async.toIO (Client.call connection echoMethod.path payload options)
    let first ← start
    let firstWake ← responseSubscription connection 1
    let second ← start
    discard <| responseSubscription connection 3
    let third ← start
    discard <| responseSubscription connection 5
    waitUntil "missing scoped monitor" 2000 do
      return (← Cancellation.TestSupport.registeredWaiters parent) == 3
    expect (!(← hasConnectionWaiter connection)) "response wait registered on the whole connection"
    let reply := fun (id : Nat) (finish : Bool) => do
      let headers ← headersFrame Headers.responseHeaders (streamId := id)
      let data ← responseFrame .data message (streamId := id)
      let trailers ← if finish then headersFrame (Headers.trailers .ok) true id else pure ByteArray.empty
      return headers ++ data ++ trailers
    let batch := (← reply 3 true) ++ (← reply 5 true)
    expect (← (Client.processInboundChunk connection batch).block) "batched replies killed the connection"
    for pending in [second, third] do
      waitUntil "batched response stalled" 2000 (IO.hasFinished pending)
      let .ok (_, data) ← pending.block | throw (IO.userError "missing batched response")
      expect (data == payload) "batched payload mismatch"
    expect (!(← IO.hasFinished firstWake)) "unrelated replies woke the first call"
    expectEq (← Cancellation.TestSupport.registeredWaiters parent) 1 "completed calls retained monitors"
    expect (← (Client.processInboundChunk connection (← reply 1 false)).block) "DATA killed the connection"
    expect (← IO.hasFinished firstWake) "response DATA failed to wake its own receiver"
    let trailers ← responseSubscription connection 1
    parent.cancel
    waitUntil "cancelled receiver stalled" 2000 (IO.hasFinished first)
    expectStatusCode (← first.block) .cancelled "cancellation after DATA"
    expect (← IO.hasFinished trailers) "cancellation missed the new response subscription"
    expectEq (← Cancellation.TestSupport.registeredWaiters parent) 0 "cancelled call retained monitor"

    -- A finisher must wait for trailers even with a buffered message.
    let .ok stream ← (Client.start connection echoMethod.path).block
      | throw (IO.userError "failed to start incremental call")
    let .ok () ← stream.closeSend.block | throw (IO.userError "failed to half-close")
    let finishing ← Async.toIO stream.finish
    let terminal ← responseSubscription connection stream.streamId (terminalOnly := true)
    let partialReply ← reply stream.streamId false
    expect (← (Client.processInboundChunk connection partialReply).block) "lost incremental reply"
    expect (!(← IO.hasFinished terminal)) "DATA woke a trailers-only waiter"
    let endReply ← headersFrame (Headers.trailers .ok) true stream.streamId
    expect (← (Client.processInboundChunk connection endReply).block) "lost incremental trailers"
    waitUntil "terminal waiter stalled" 2000 (IO.hasFinished finishing)
    let .ok (status, _, _) ← finishing.block | throw (IO.userError "lost terminal status")
    expect status.isOk "unexpected incremental status"
    let .ok () ← shared.close | throw (IO.userError "stream-local test close failed")
    let frames ← readRequestFrames peer
    for id in [1, 3, 5] do
      let sent := frames.filter fun frame =>
        frame.header.streamId == id && frame.header.frameType == .data
      let some frame := sent[0]? | throw (IO.userError s!"stream {id} sent no DATA")
      expect (sent.size == 1 && frame.payload == message &&
        _root_.Http2.FrameFlag.has frame.header.flags _root_.Http2.FrameFlag.endStream)
        s!"stream {id} did not send exactly one complete request"
  finally
    parent.cancel
    discard <| shared.close
    try peer.shutdown.block catch _ => pure ()

/-- A single small request still needs flow-control credit. With no
initial credit, admission must commit only HEADERS, then retry DATA at
the original offset as soon as the window opens. -/
private def testFixedRequestWindow : IO Unit := do
  let (shared, connection, peer) ← connectManagedPeer
  try
    setPeerLimit peer connection 1
    let setWindow := fun (size : Nat) => do
      let .ok settings := _root_.Http2.Settings.frame #[{ id := .initialWindowSize, value := size }]
        | throw (IO.userError "invalid window")
      let .ok bytes := _root_.Http2.Frame.encode settings | throw (IO.userError "settings encoding")
      expect (← (Client.processInboundChunk connection bytes).block) "window change failed"
    setWindow 0
    let payload := "credit".toUTF8
    let .ok message := Message.encode { data := payload }
      | throw (IO.userError "request encoding")
    let pending ← Async.toIO (Client.call connection echoMethod.path payload)
    waitUntil "fixed request bypassed window" 2000 (hasConnectionWaiter connection)
    setWindow message.size
    discard <| responseSubscription connection 1
    let reply := (← headersFrame Headers.responseHeaders) ++ (← responseFrame .data message) ++
      (← headersFrame (Headers.trailers .ok) true)
    expect (← (Client.processInboundChunk connection reply).block) "reply rejected"
    waitUntil "flow-controlled request stalled" 2000 (IO.hasFinished pending)
    let .ok (_, data) ← pending.block | throw (IO.userError "flow-controlled request failed")
    expectEq data payload "wrong echo"
    let .ok () ← shared.close | throw (IO.userError "window test close failed")
    let frames ← readRequestFrames peer
    let data := frames.filter fun frame =>
      frame.header.streamId == 1 && frame.header.frameType == .data
    expectEq (data.foldl (fun bytes frame => bytes ++ frame.payload) ByteArray.empty) message
      "request bytes lost or duplicated after window update"
    expectEq (data.filter fun frame =>
      _root_.Http2.FrameFlag.has frame.header.flags _root_.Http2.FrameFlag.endStream).size 1
      "missing or repeated END_STREAM"
  finally
    discard <| shared.close
    try peer.shutdown.block catch _ => pure ()

/-- Exercise both the invalid media type and a peer that never sends trailers.
The latter must receive RST_STREAM while its connection is still usable. -/
private def testRawUnaryRejections : IO Unit := do
  let .ok message := Message.encode { data := "hello".toUTF8 }
    | throw (IO.userError "response message encoding failed")
  let data ← responseFrame .data message
  let trailers ← headersFrame (Headers.trailers .ok) true
  for contentType in ["text/plain", "application/grpc"] do
    let (connection, peer) ← connectRawPeer
    try
      setPeerLimit peer connection 2
      let pending ← Async.toIO (Client.call connection echoMethod.path "request".toUTF8)
      discard <| responseSubscription connection 1
      let headers ← headersFrame <| _root_.Http2.Headers.empty.insert ":status" "200"
        |>.insert "content-type" contentType
      if contentType == "text/plain" then
        (peer.send (headers ++ data ++ trailers)).block
      else
        (peer.send (headers ++ data)).block
        waitUntil "first unary response not consumed" 2000 do
          connection.state.atomically do
            pure ((← get).calls.any fun call =>
              call.remainingResponses == some 0 && call.inbound.isEmpty)
        (peer.send data).block
      waitUntil "client waited for peer EOF or trailers" 2000 (IO.hasFinished pending)
      let .error status ← Async.block (Async.ofAsyncTask pending)
        | throw (IO.userError "malformed unary response succeeded")
      let expected := if contentType == "text/plain" then "content-type" else "got 2"
      expect (status.code == .internal && status.messageD.contains expected)
        s!"unexpected unary error {status.messageD}"
      let state ← connection.state.atomically get
      expect (state.calls.isEmpty && state.dead.isNone)
        "malformed response leaked a call or failed the whole connection"
      if contentType == "application/grpc" then
        let reset ← IO.asTask do
          let mut wire := ByteArray.empty
          repeat
            let some bytes ← (peer.recv? 4096).block
              | throw (IO.userError "EOF before RST_STREAM")
            wire := wire ++ bytes
            if let .ok frames := _root_.Http2.Frame.decodeAll wire then
              if frames.any (fun f => f.header.frameType == .rstStream && f.header.streamId == 1) then
                return ()
        waitUntil "client did not reset overfull unary stream" 2000 (IO.hasFinished reset)
        if let .error err ← IO.wait reset then throw err
    finally
      (Client.close connection).block
      try peer.shutdown.block catch _ => pure ()

private def sendEarlyTrailers (peer : TCP.Socket.Client) (streamId : Nat) (code : Code) : IO Unit := do
  let .ok (payload, _) := _root_.Http2.Hpack.encodeHeaderBlock {}
      (Headers.responseHeaders.insert "grpc-status" code.toHeaderValue)
    | throw (IO.userError "could not encode early trailers")
  let .ok bytes := _root_.Http2.Frame.encode {
    header := {
      length := payload.size
      streamId
      frameType := .headers
      flags := _root_.Http2.FrameFlag.endHeaders ||| _root_.Http2.FrameFlag.endStream
    }
    payload
  } | throw (IO.userError "could not encode early HEADERS")
  (peer.send bytes).block

private def setZeroStreamWindow (peer : TCP.Socket.Client) (connection : Client.Connection) :
    IO Unit := do
  let .ok settings := _root_.Http2.Settings.frame #[{ id := .initialWindowSize, value := 0 }]
    | throw (IO.userError "invalid stream window")
  let .ok wire := _root_.Http2.Frame.encode settings
    | throw (IO.userError "could not encode stream window")
  (peer.send wire).block
  waitUntil "client did not apply zero stream window" 2000 do
    connection.state.atomically do
      pure ((← get).protocol.peerSettings.initialWindowSize == 0)

private def expectNoParentWaiters (owner : Cancellation) : IO Unit := do
  expectEq (← Cancellation.TestSupport.registeredWaiters owner) 0
    "completed call retained a cancellation registration"

/-- A stalled request and receive share one local transition. The public
status reflects the reason, while the certified record keeps its sentinel. -/
private def testRawLocalFailure (reason : Grpc.CancellationReason) : IO Unit := do
  let (connection, peer) ← connectRawPeer
  let parent ← Cancellation.create
  try
    setZeroStreamWindow peer connection
    let timeout := if reason == .deadline then some "400m" else none
    let .ok call ← (Client.start connection echoMethod.path {
        timeout, scope := { cancellation := some parent.signal } }).block
      | throw (IO.userError "scoped streaming admission failed")
    let sending ← Async.toIO (call.send "blocked".toUTF8)
    let receiving ← Async.toIO call.recv?
    waitUntil "monitor never subscribed to the parent" 2000 do
      return (← Cancellation.TestSupport.registeredWaiters parent) == 1
    if reason != .deadline then discard <| parent.cancelWith reason
    waitUntil "local transition did not wake blocked operations" 2000 do
      return (← IO.hasFinished sending) && (← IO.hasFinished receiving)
    let status := reason.toStatus
    expectStatusCode (← sending.block) status.code "blocked send lost scope status"
    expectStatusCode (← receiving.block) status.code "blocked receive lost scope status"
    expectStatusCode (← call.closeSend.block) status.code "half-close lost scope status"
    expectNoParentWaiters parent
    let some record := (← connection.state.atomically get).calls[0]?
      | throw (IO.userError "lost the terminal record before finish")
    expectEq record.failure (some (Status.cancelled "call cancelled locally"))
      "raw scope changed the proven sentinel"
    expectEq record.localCancellationReason (some reason) "missing committed local reason"
    expectEq record.effectiveFailure? (some status) "wrong raw status"
    expect (!(← call.cancelIfActive.block)) "local cancellation committed twice"
    let .error actual ← call.finish.block | throw (IO.userError "local cancellation succeeded")
    expectEq actual status "raw finish disagreed with send and receive"
    expect (← connection.state.atomically do return (← get).calls.isEmpty)
      "cancelled record outlived finish"
  finally
    (Client.close connection).block
    try peer.shutdown.block catch _ => pure ()

/-- Parent registrations disappear even when an incremental handle is kept
after its peer has sent the final frame, or when the connection closes. -/
private def testTerminalMonitorRetirement : IO Unit := do
  let (connection, peer) ← connectRawPeer
  let parent ← Cancellation.create
  let options : Client.CallOptions := {
    timeout := some "1H", scope := { cancellation := some parent.signal } }
  let openCall : IO Client.Call := do
    let .ok call ← (Client.start connection echoMethod.path options).block
      | throw (IO.userError "could not open monitored stream")
    waitUntil "scoped call did not subscribe" 2000 do
      return (← Cancellation.TestSupport.registeredWaiters parent) == 1
    return call
  try
    setPeerLimit peer connection 1
    for code in [Code.ok, .permissionDenied, .cancelled] do
      let call ← openCall
      let .ok () ← call.closeSend.block | throw (IO.userError "monitored half-close failed")
      sendEarlyTrailers peer call.streamId code
      waitUntil "trailers retained a parent registration until finish" 2000 do
        return (← Cancellation.TestSupport.registeredWaiters parent) == 0
      expect (!(← call.cancelIfActive.block)) "late cancellation replaced peer trailers"
      let .ok (status, _, _) ← call.finish.block | throw (IO.userError "lost peer terminal")
      expectEq status.code code "peer status changed on monitor retirement"
    let reset ← openCall
    (peer.send (← responseFrame .rstStream ⟨#[0, 0, 0, 8]⟩ 0 reset.streamId)).block
    waitUntil "peer reset retained a parent registration" 2000 do
      return (← Cancellation.TestSupport.registeredWaiters parent) == 0
    expectStatusCode (← reset.finish.block) .cancelled "peer reset"
    let explicit ← openCall
    -- Ownership follows the connection record, even across handle copies.
    let copy : Client.Call := { connection, streamId := explicit.streamId }
    copy.cancel.block
    expectNoParentWaiters parent
    expectStatusCode (← explicit.finish.block) .cancelled "explicit cancel"
    let bodyResult ← (Client.withCall connection echoMethod.path
      (fun _ => pure (.ok 7)) options).block
    expectEq bodyResult.toOption (some 7) "incremental scope lost the body result"
    expectNoParentWaiters parent
    let threw ← try
      let _ ← (Client.withCall (α := Unit) connection echoMethod.path
        (fun _ => throw (IO.userError "body failed")) options).block
      pure false
    catch _ => pure true
    expect threw "scoped body exception was swallowed"
    expectNoParentWaiters parent
    expect (← connection.state.atomically do return (← get).calls.isEmpty)
      "withCall left an unfinished incremental call"
    let closed ← openCall
    (Client.close connection).block
    expectNoParentWaiters parent
    expectStatusCode (← closed.finish.block) .cancelled "locally closed connection"
  finally
    (Client.close connection).block
    try peer.shutdown.block catch _ => pure ()

private def testAggregateLocalFailure : IO Unit := do
  let (connection, peer) ← connectRawPeer
  try
    setZeroStreamWindow peer connection
    for streaming in [true, false] do
      let owner ← Cancellation.create
      let options : Client.CallOptions := {
        scope := { cancellation := some owner.signal }
        timeout := if streaming then none else some "150m" }
      let pending ← Async.toIO <| if streaming then
          Client.serverStreaming connection echoMethod.path .empty options
        else Client.callRaw connection echoMethod.path #[.empty] options
      waitUntil "aggregate request did not block on flow control" 2000 (hasConnectionWaiter connection)
      if streaming then owner.cancel
      waitUntil "aggregate request remained blocked" 2000 (IO.hasFinished pending)
      expectStatusCode (← pending.block) (if streaming then .cancelled else .deadlineExceeded)
        "aggregate call lost its local status"
      expectNoParentWaiters owner
      expect (← connection.state.atomically do return (← get).calls.isEmpty)
        "aggregate failure retained a call"
  finally
    (Client.close connection).block
    try peer.shutdown.block catch _ => pure ()

/-- The sender cannot reach receive while its request is flow-controlled.
The reader must reject message two without trailers or a WINDOW_UPDATE. -/
private def testManagedUnaryCardinalityDuringSend : IO Unit := do
  let (shared, connection, peer) ← connectManagedPeer
  try
    setZeroStreamWindow peer connection
    let codec := fun bytes : ByteArray => (Except.ok bytes : Except Unit ByteArray)
    let pending ← IO.asTask (shared.unary echoMethod codec codec ByteArray.empty) .dedicated
    waitUntil "managed request did not block on stream credit" 2000 (hasConnectionWaiter connection)
    let headers ← headersFrame Headers.responseHeaders
    let .ok message := Message.encode { data := ByteArray.empty }
      | throw (IO.userError "could not encode empty response")
    let data ← responseFrame .data (message ++ message)
    (peer.send (headers ++ data)).block
    waitUntil "managed unary call waited for trailers, credit or deadline" 2000 (IO.hasFinished pending)
    let .ok (.error (.rpc status none)) ← IO.wait pending
      | throw (IO.userError "expected a managed unary cardinality error")
    expectEq status (.internal "expected exactly one response message, got 2")
      s!"unexpected managed unary failure: {status.messageD}"
    let state ← connection.state.atomically get
    expect state.calls.isEmpty "managed unary failure left the call registered"
    expectEq state.protocol.outboundConnectionWindow 65535 "request DATA escaped the zero window"
  finally
    try peer.shutdown.block catch _ => pure ()
    discard <| shared.close

/-- With no stream credit the peer can finish the call before the client
sends even the gRPC length prefix. Only a peer rejection can settle it. -/
private def testEarlyTrailersDuringSend : IO Unit := do
  for code in [Code.ok, .unauthenticated, .permissionDenied, .invalidArgument] do
    let (connection, peer) ← connectRawPeer
    try
      setZeroStreamWindow peer connection
      let pending ← Async.toIO (Client.serverStreaming connection echoMethod.path "request".toUTF8)
      waitUntil "request did not block on stream credit" 2000 (hasConnectionWaiter connection)
      sendEarlyTrailers peer 1 code
      waitUntil "early trailers stranded request" 2000 (IO.hasFinished pending)
      let .ok result ← Async.block (Async.ofAsyncTask pending)
        | throw (IO.userError "early peer trailers became a transport failure")
      expectEq (result.trailers.get? "grpc-status") (some code.toHeaderValue)
        "early trailers were lost"
      if code == .ok then
        expectEq result.status (.internal "server already completed the call")
          "early OK masked failed request transmission"
      else
        expectEq result.status.code code "early peer rejection was masked"
      let state ← connection.state.atomically get
      expect state.calls.isEmpty "early trailers left the call registered"
      expectEq state.protocol.outboundConnectionWindow 65535 "request DATA escaped the zero window"
    finally
      (Client.close connection).block
      try peer.shutdown.block catch _ => pure ()

/-- A synchronous rejection of DATA (including the empty half-close) must
already be visible to the sender, even before the reader runs. -/
private def testRejectedRequestData : IO Unit := do
  for halfClose in [false, true] do
    let (connection, peer) ← connectRawPeer
    try
      let .ok call ← (Client.start connection echoMethod.path).block
        | throw (IO.userError "could not start request before writer rejection")
      connection.writerBudget.close
      let .error failure ← (if halfClose then call.closeSend else call.send .empty).block
        | throw (IO.userError "client reported rejected DATA as sent")
      expectEq failure.messageD "gRPC writer queue capacity exceeded" "lost queue failure"
      let .error terminal ← call.finish.block
        | throw (IO.userError "rejected DATA did not fail pending call")
      expectEq terminal failure "send and finish disagreed about queue failure"
    finally
      (Client.close connection).block
      try peer.shutdown.block catch _ => pure ()

/-- The peer finishes before the request does and then stays silent. Either
local path that closes this stream must wake the next caller. -/
private def testEarlyTrailersReleaseCapacity : IO Unit := do
  for halfClose in [true, false] do
    let (connection, peer) ← connectRawPeer
    try
      setPeerLimit peer connection 1
      let .ok holder ← (Client.start connection echoMethod.path).block
        | throw (IO.userError "could not occupy the only stream")
      sendEarlyTrailers peer holder.streamId .ok
      waitUntil "missing early trailers" 2000 do
        connection.state.atomically do
          pure ((← get).calls.any (·.trailers.isSome))
      let next ← Async.toIO (Client.start connection echoMethod.path)
      waitUntil "early trailers freed the slot prematurely" 2000 (hasConnectionWaiter connection)
      if halfClose then discard <| holder.closeSend.block
      else discard <| holder.finish.block
      waitUntil "local close stranded admission" 2000 (IO.hasFinished next)
      let .ok live ← Async.block (Async.ofAsyncTask next)
        | throw (IO.userError "early trailers prevented stream admission")
      if halfClose then discard <| holder.finish.block
      live.cancel.block
      discard <| live.finish.block
    finally
      (Client.close connection).block
      try peer.shutdown.block catch _ => pure ()

def testPeerEofRetiresClient : IO Unit := do
  let (connection, peer) ← connectRawPeer
  setPeerLimit peer connection 0
  let pending ← Async.toIO (Client.start connection echoMethod.path)
  waitUntil "call did not wait for capacity before EOF" 2000 (hasConnectionWaiter connection)
  (peer.shutdown).block
  -- The SETTINGS acknowledgement may still be in flight. Keep the peer's
  -- read side alive through FIN so this exercises a clean half-close.
  let draining ← Async.toIO (show Async Unit from do
    while (← peer.recv? 4096).isSome do pure ())
  waitUntil "peer EOF stranded admission" 2000 (IO.hasFinished pending)
  expectStatusCode (← Async.block (Async.ofAsyncTask pending)) .unavailable
    "peer EOF while waiting for capacity"
  expect (!(← hasConnectionWaiter connection)) "peer EOF retained a capacity waiter"
  waitUntil "peer EOF did not retire client background owners" 5000 do
    Client.backgroundTasksFinished connection
  Async.block (Client.close connection)
  waitUntil "raw peer did not receive FIN" 5000 (IO.hasFinished draining)
  draining.block

def testProtocolErrorRetiresClient : IO Unit := do
  let (connection, peer) ← connectRawPeer
  let malformed : _root_.Http2.Frame := {
    header := {
      length := 0
      frameType := .data
      flags := 0
      streamId := 0
    }
  }
  let wire ← match _root_.Http2.Frame.encode malformed with
    | .ok wire => pure wire
    | .error error => throw (IO.userError error.messageD)
  (peer.send wire).block
  waitUntil "protocol error did not retire client background owners" 5000 do
    Client.backgroundTasksFinished connection
  let dead ← connection.state.atomically do pure (← get).dead
  expect dead.isSome "protocol-error retirement did not mark the client dead"
  Async.block (Client.close connection)
  try (peer.shutdown).block catch _ => pure ()

public def main : IO Unit := do
  testRetainedDecodedResponseBound
  testProvisionalCancellation
  testRawUnaryRejections
  testStreamLocalResponses
  testFixedRequestWindow
  testPrunedUnaryResponse
  IO.println "client retained decoded-response bound ok"

  let zeroReadRejected ← try
    let invalid ← Client.connect { readSize := 0 }
    Async.block (Client.close invalid)
    pure false
  catch error =>
    expect (error.toString.contains "readSize must be positive")
      s!"zero readSize returned the wrong error: {error}"
    pure true
  expect zeroReadRejected "zero readSize unexpectedly opened a client connection"

  let oversizedWindowRejected ← try
    let invalid ← Client.connect {
      maxReceiveMessageSize := _root_.Http2.Connection.maximumWindowSize
    }
    Async.block (Client.close invalid)
    pure false
  catch error =>
    expect (error.toString.contains "largest safe HTTP/2 stream receive window")
      s!"oversized receive window returned the wrong error: {error}"
    pure true
  expect oversizedWindowRejected
    "oversized receive window unexpectedly opened a client connection"
  IO.println "client pre-ownership configuration validation ok"

  for reason in [Grpc.CancellationReason.deadline, .peerReset, .shutdown, .cancelled] do
    testRawLocalFailure reason
  testTerminalMonitorRetirement
  testAggregateLocalFailure
  IO.println "raw deadlines, cancellation, typed aggregate failures and exact monitor retirement ok"
  testPreAdmissionScopes
  testManagedStreamAdmission
  testManagedUnaryCardinalityDuringSend
  IO.println "managed unary rejects a second response while sending is blocked"
  testReversedAdmissionTokens
  IO.println "concurrent reversed admission tokens ok"
  testEarlyTrailersDuringSend
  testRejectedRequestData
  IO.println "early trailers during flow-controlled request send ok"
  testEarlyTrailersReleaseCapacity
  IO.println "managed stream admission cancellation and deadline ok"
  testPeerEofRetiresClient
  IO.println "client peer-EOF retirement ok"
  testProtocolErrorRetiresClient
  IO.println "client protocol-error retirement ok"

  let server ← Grpc.Server.serve (← IO.ofExcept testRegistry) {
    address := Http2.Server.loopback 0
  }
  let port := match server.localAddress with
    | .v4 addr => addr.port
    | .v6 addr => addr.port
  let client ← Client.connect { address := Http2.Server.loopback port }

  -- unary echo
  let payload := repeatByte 64 42
  match ← Async.block (Client.call client "/lean.example.proto.NoteService/Echo" payload) with
  | .error status => throw (IO.userError s!"echo failed: {status.messageD}")
  | .ok (_, response) =>
      expectEq response payload "echo response should match request"
  IO.println "client unary echo ok"

  -- second call on the same connection (stream id advance + HPACK state reuse)
  let payload2 := repeatByte 10 1
  match ← Async.block (Client.call client "/lean.example.proto.NoteService/Echo" payload2) with
  | .error status => throw (IO.userError s!"second echo failed: {status.messageD}")
  | .ok (_, response) =>
      expectEq response payload2 "second echo response should match request"
  IO.println "client connection reuse ok"

  -- The shared stream phase is the source of truth for request half-close, so
  -- repeated closeSend calls are idempotent without parallel client flags.
  let streaming ← Async.block (Client.start client
    "/lean.example.proto.NoteService/Echo")
  let streaming ← match streaming with
    | .ok call => pure call
    | .error status => throw (IO.userError s!"streaming echo start failed: {status.messageD}")
  match ← Async.block (streaming.send payload2) with
  | .ok () => pure ()
  | .error status => throw (IO.userError s!"streaming echo send failed: {status.messageD}")
  match ← Async.block streaming.closeSend with
  | .ok () => pure ()
  | .error status => throw (IO.userError s!"streaming echo close failed: {status.messageD}")
  match ← Async.block streaming.closeSend with
  | .ok () => pure ()
  | .error status => throw (IO.userError s!"repeated closeSend failed: {status.messageD}")
  expectStatusCode (← Async.block (streaming.send payload2)) .internal
    "send after closeSend"
  match ← Async.block streaming.recv? with
  | .ok (some response) =>
      expectEq response payload2 "streaming echo should return its response"
  | .ok none => throw (IO.userError "streaming echo ended before its response")
  | .error status => throw (IO.userError s!"streaming echo receive failed: {status.messageD}")
  match ← Async.block streaming.recv? with
  | .ok none => pure ()
  | .ok (some _) => throw (IO.userError "streaming echo returned an extra response")
  | .error status => throw (IO.userError s!"streaming echo completion failed: {status.messageD}")
  match ← Async.block streaming.finish with
  | .ok (status, _, _) => expectEq status.code Code.ok "streaming echo should finish OK"
  | .error status => throw (IO.userError s!"streaming echo finish failed: {status.messageD}")
  IO.println "client protocol-owned half-close ok"

  -- error status propagation
  match ← Async.block (Client.call client "/lean.example.proto.NoteService/Fail" payload) with
  | .ok _ => throw (IO.userError "expected error status from Fail")
  | .error status => do
      expectEq status.code Code.invalidArgument "Fail should surface INVALID_ARGUMENT"
      expectEq status.message (some "nope") "grpc-message should round-trip"
  IO.println "client error propagation ok"

  -- unimplemented method → trailers-only response
  match ← Async.block (Client.call client "/lean.example.proto.NoteService/Missing" payload) with
  | .ok _ => throw (IO.userError "expected error status for unknown method")
  | .error status =>
      expectEq status.code Code.unimplemented "unknown method should be UNIMPLEMENTED"
  IO.println "client trailers-only ok"

  -- A local cancellation closes the protocol stream through RST_STREAM while
  -- leaving the multiplexed connection available for later calls.
  let cancelled ← Async.block (Client.start client
    "/lean.example.proto.NoteService/Echo")
  let cancelled ← match cancelled with
    | .ok call => pure call
    | .error status => throw (IO.userError s!"cancelled call start failed: {status.messageD}")
  expectEq (← Async.block cancelled.cancelIfActive) true
    "active local cancellation should report its atomic commit"
  expectEq (← Async.block cancelled.cancelIfActive) false
    "a repeated cancellation must not claim another terminal commit"
  Async.block cancelled.cancel
  expectStatusCode (← Async.block cancelled.recv?) .cancelled
    "locally cancelled receive"
  expectStatusCode (← Async.block cancelled.finish) .cancelled
    "locally cancelled finish"
  expectEq (← Async.block cancelled.cancelIfActive) false
    "a retired call must not claim a cancellation commit"
  match ← Async.block (Client.call client
      "/lean.example.proto.NoteService/Echo" payload2) with
  | .error status =>
      throw (IO.userError s!"call after cancellation failed: {status.messageD}")
  | .ok (_, response) =>
      expectEq response payload2 "connection should remain usable after cancellation"
  IO.println "client protocol-owned cancellation ok"

  -- large response (exceeds 65535 connection/stream windows → client must
  -- send WINDOW_UPDATE for the server to finish; response is gzip-compressed)
  match ← Async.block (Client.call client "/lean.example.proto.NoteService/Big" ByteArray.empty) with
  | .error status => throw (IO.userError s!"big response failed: {status.messageD}")
  | .ok (_, response) =>
      expectEq response.size 200000 "large response should arrive complete"
      expectEq response (repeatByte 200000 7) "large response content should match"
  IO.println "client large response + flow control ok"

  -- large request (exceeds windows in the other direction)
  let bigPayload := repeatByte 150000 9
  match ← Async.block (Client.call client "/lean.example.proto.NoteService/Echo" bigPayload) with
  | .error status => throw (IO.userError s!"big request failed: {status.messageD}")
  | .ok (_, response) =>
      expectEq response.size 150000 "large request should echo back complete"
  IO.println "client large request + flow control ok"

  -- Per-connection message caps reject a request before framing and a response
  -- as soon as its declared wire length is available.
  let limited ← Client.connect {
    address := Http2.Server.loopback port
    maxSendMessageSize := 32
    maxReceiveMessageSize := 64
  }
  expectStatusCode
    (← Async.block (Client.call limited
      "/lean.example.proto.NoteService/Echo" (repeatByte 33 1)))
    .resourceExhausted "oversized request"

  let receiveLimited ← Async.block (Client.start limited
    "/lean.example.proto.NoteService/Big")
  let receiveLimited ← match receiveLimited with
    | .ok call => pure call
    | .error status => throw (IO.userError s!"limited response start failed: {status.messageD}")
  match ← Async.block (receiveLimited.send ByteArray.empty) with
  | .ok () => pure ()
  | .error status => throw (IO.userError s!"limited response send failed: {status.messageD}")
  match ← Async.block receiveLimited.closeSend with
  | .ok () => pure ()
  | .error status => throw (IO.userError s!"limited response close failed: {status.messageD}")
  expectStatusCode (← Async.block receiveLimited.recv?)
    .resourceExhausted "oversized response"
  expectStatusCode (← Async.block receiveLimited.finish)
    .resourceExhausted "oversized response finish"

  -- Rejecting one stream must not poison the multiplexed connection.
  let smallPayload := repeatByte 16 3
  match ← Async.block (Client.call limited
      "/lean.example.proto.NoteService/Echo" smallPayload) with
  | .error status =>
      throw (IO.userError s!"call after oversized response failed: {status.messageD}")
  | .ok (_, response) =>
      expectEq response smallPayload
        "connection should remain usable after rejecting an oversized response"
  Async.block (Client.close limited)
  IO.println "client request/response message caps ok"

  let mut closeTasks := #[]
  for _ in [0:16] do
    closeTasks := closeTasks.push (← IO.asTask (Async.block (Client.close client)))
  for task in closeTasks do
    match ← IO.wait task with
    | .ok () => pure ()
    | .error error => throw error
  Async.block (Client.close client)
  expect (← Client.backgroundTasksFinished client)
    "concurrent client close left a background owner running"
  IO.println "client concurrent and repeated close ok"
  Grpc.Server.shutdown server
  IO.println "all client assertions passed"
