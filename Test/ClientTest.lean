import Std.Async.TCP
import Std.Sync.Barrier

import Grpc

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
        s!"{msg}: got {repr status.code}, expected {repr expected}"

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

def testRegistry : Registry :=
  Registry.empty
    |>.registerUnary echoMethod (fun request => do
        pure {
          metadata := _root_.Http2.Headers.empty.insert "handled-by" "lean-http2",
          data := request.data,
          status := Status.ok
        })
    |>.registerUnary failMethod (fun _ => do
        throw (Status.invalidArgument "nope"))
    |>.registerUnary bigMethod (fun _ => do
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

private def readHeaderStreams (peer : TCP.Socket.Client) : IO (Array Nat) := do
  let mut wire := ByteArray.empty
  while true do
    let some chunk ← (peer.recv? 4096).block | break
    wire := wire.append chunk
  let preface := _root_.Http2.connectionPreface
  expectEq (wire.extract 0 preface.size) preface "missing HTTP/2 connection preface"
  let .ok frames := _root_.Http2.Frame.decodeAll (wire.extract preface.size wire.size)
    | throw (IO.userError "invalid HTTP/2 request frames")
  pure <| frames.filterMap fun frame =>
    if frame.header.frameType == .headers then some frame.header.streamId else none

/-- Hold the sole slot open until both managed invocations have returned.
Releasing it must admit only the live waiter, with no deferred HEADERS from
the expired or cancelled calls. Check the bytes actually seen by the peer. -/
private def testManagedStreamAdmission : IO Unit := do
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
    let deadline := (← IO.monoMsNow) + 5000
    (Client.startBefore conn echoMethod.path deadline (some first) (fun _ => {}) (some second)).block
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

/-- With no stream credit the peer can finish the call before the client
sends even the gRPC length prefix. Only a peer rejection can settle it. -/
private def testEarlyTrailersDuringSend : IO Unit := do
  for code in [Code.ok, .unauthenticated, .permissionDenied, .invalidArgument] do
    let (connection, peer) ← connectRawPeer
    try
      let .ok settings := _root_.Http2.Settings.frame #[{ id := .initialWindowSize, value := 0 }]
        | throw (IO.userError "invalid stream window")
      let .ok wire := _root_.Http2.Frame.encode settings
        | throw (IO.userError "could not encode stream window")
      (peer.send wire).block
      waitUntil "client did not apply zero stream window" 2000 do
        connection.state.atomically do
          pure ((← get).protocol.peerSettings.initialWindowSize == 0)
      let pending ← Async.toIO (Client.serverStreaming connection echoMethod.path "request".toUTF8)
      waitUntil "request did not block on stream credit" 2000 (hasConnectionWaiter connection)
      sendEarlyTrailers peer 1 code
      waitUntil "early trailers stranded request" 2000 (IO.hasFinished pending)
      let result ← Async.block (Async.ofAsyncTask pending)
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
  waitUntil "peer EOF stranded admission" 2000 (IO.hasFinished pending)
  expectStatusCode (← Async.block (Async.ofAsyncTask pending)) .unavailable
    "peer EOF while waiting for capacity"
  expect (!(← hasConnectionWaiter connection)) "peer EOF retained a capacity waiter"
  waitUntil "peer EOF did not retire client background owners" 5000 do
    Client.backgroundTasksFinished connection
  Async.block (Client.close connection)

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

def main : IO Unit := do
  testRetainedDecodedResponseBound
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

  testManagedStreamAdmission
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

  let server ← Grpc.Server.serve testRegistry {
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
