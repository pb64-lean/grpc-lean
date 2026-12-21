import Std.Async.TCP
import Std.Async.Timer

import Grpc

open Grpc

def expect (cond : Bool) (msg : String) : IO Unit := do
  if cond then pure () else throw (IO.userError msg)

def expectEq [BEq α] (actual expected : α) (msg : String) : IO Unit := do
  expect (actual == expected) msg

def expectStatusOk [Repr ε] (result : Except ε α) : IO α := do
  match result with
  | .ok value => pure value
  | .error error => throw (IO.userError (repr error).pretty)

def expectStatusError (result : Except Status α) : IO Status := do
  match result with
  | .ok _ => throw (IO.userError "expected gRPC status error")
  | .error status => pure status

def u32be (n : Nat) : ByteArray :=
  ByteArray.empty
    |>.push (UInt8.ofNat ((n / 16777216) % 256))
    |>.push (UInt8.ofNat ((n / 65536) % 256))
    |>.push (UInt8.ofNat ((n / 256) % 256))
    |>.push (UInt8.ofNat (n % 256))

def grpcMessageBytes (data : ByteArray) : ByteArray :=
  (ByteArray.empty.push 0).append ((u32be data.size).append data)

def repeatByte (count : Nat) (value : UInt8) : ByteArray :=
  ByteArray.mk (Array.replicate count value)

def echoMethod : MethodName :=
  { service := "lean.example.proto.NoteService", method := "Echo" }

def echoRegistry : Except DuplicateMethod Registry :=
  Registry.empty.registerUnary echoMethod fun request => do
    pure { metadata := _root_.Http2.Headers.empty, data := request.data, status := Status.ok }

def requestHeadersForPath (path : String) : _root_.Http2.Headers :=
  _root_.Http2.Headers.empty
    |>.insert ":method" "POST"
    |>.insert ":scheme" "http"
    |>.insert ":path" path
    |>.insert "content-type" "application/grpc"
    |>.insert "te" "trailers"

def requestHeaders : _root_.Http2.Headers :=
  requestHeadersForPath "/lean.example.proto.NoteService/Echo"

def clientSettingsWire : IO ByteArray := do
  let frame ← expectStatusOk (_root_.Http2.Settings.frame #[])
  expectStatusOk (_root_.Http2.Frame.encode frame)

def encodedRequestHeaderBlock : IO ByteArray := do
  let encoded ← expectStatusOk (_root_.Http2.Hpack.encodeHeaderBlock {} requestHeaders)
  pure encoded.1

def frameWire (frameType : _root_.Http2.FrameType) (flags : UInt8) (streamId : Nat)
    (payload : ByteArray) : IO ByteArray := do
  expectStatusOk (_root_.Http2.Frame.encode {
    header := {
      length := payload.size,
      frameType := frameType,
      flags := flags,
      streamId := streamId
    },
    payload := payload
  })

partial def awaitFrame (emittedRef : IO.Ref (Array _root_.Http2.Frame))
    (want : _root_.Http2.FrameType) (attempts : Nat) : IO Bool := do
  let emitted ← emittedRef.get
  let found := emitted.any fun frame =>
    frame.header.frameType == want && frame.header.streamId == 1
  if found then
    pure true
  else if attempts == 0 then
    pure false
  else do
    IO.sleep 10
    awaitFrame emittedRef want (attempts - 1)

def sharedConnection : IO (Std.Mutex Grpc.Http2.Connection.State × IO.Ref (Array _root_.Http2.Frame)) := do
  let initial := Grpc.Http2.Connection.initialState
  let stateMutex ← Std.Mutex.new {
    initial with
    protocol := {
      initial.protocol with
      prefaceReceived := true
      receivedSettings := true
    }
  }
  let emittedRef ← IO.mkRef (#[] : Array _root_.Http2.Frame)
  pure (stateMutex, emittedRef)

/-- A handler that dies with an IO error still produces a gRPC status response. -/
def testHandlerCrashReturnsStatus : IO Unit := do
  let registry ← IO.ofExcept <| Registry.empty.registerUnary echoMethod fun _ =>
    ExceptT.mk (throw (IO.userError "handler crashed") : Std.Async.Async (Except Status UnaryResponse))
  let headerBlock ← encodedRequestHeaderBlock
  let headersWire ← frameWire _root_.Http2.FrameType.headers _root_.Http2.FrameFlag.endHeaders 1 headerBlock
  let body := grpcMessageBytes (repeatByte 3 5)
  let dataWire ← frameWire _root_.Http2.FrameType.data _root_.Http2.FrameFlag.endStream 1 body
  let (stateMutex, emittedRef) ← sharedConnection
  let emit (frames : Array _root_.Http2.Frame) : IO Unit :=
    emittedRef.modify fun out => out.append frames
  let wire := ((← clientSettingsWire).append headersWire).append dataWire
  match ← Std.Async.Async.block <| Grpc.Http2.Connection.processBytesSharedWithOwned registry stateMutex wire emit with
  | .error status => throw (IO.userError status.message)
  | .ok () => pure ()
  let sawResponse ← awaitFrame emittedRef _root_.Http2.FrameType.headers 100
  expect sawResponse "crashed handler should still produce a response with a gRPC status"

partial def awaitTaskFinished (task : Task α) (remainingMilliseconds : Nat) : IO Bool := do
  if ← IO.hasFinished task then
    pure true
  else if remainingMilliseconds == 0 then
    pure false
  else
    IO.sleep 1
    awaitTaskFinished task (remainingMilliseconds - 1)

partial def awaitNoActiveDispatches (stateMutex : Std.Mutex Grpc.Http2.Connection.State)
    (remainingMilliseconds : Nat) : IO Bool := do
  let state ← stateMutex.atomically get
  if state.activeDispatches.isEmpty && state.retiringCalls.isEmpty then
    pure true
  else if remainingMilliseconds == 0 then
    pure false
  else
    IO.sleep 1
    awaitNoActiveDispatches stateMutex (remainingMilliseconds - 1)

partial def awaitFlag (flag : IO.Ref Bool) (remainingMilliseconds : Nat) : IO Bool := do
  if ← flag.get then
    pure true
  else if remainingMilliseconds == 0 then
    pure false
  else
    IO.sleep 1
    awaitFlag flag (remainingMilliseconds - 1)

structure SocketFrameState where
  decoder : _root_.Http2.Frame.DecodeState := {}
  frames : Array _root_.Http2.Frame := #[]

partial def readSocketFramesUntil (client : Std.Async.TCP.Socket.Client)
    (state : SocketFrameState) (done : Array _root_.Http2.Frame -> Bool) : IO SocketFrameState := do
  if done state.frames then
    pure state
  else
    match ← (client.recv? 8192).block with
    | none => pure state
    | some chunk =>
        let decoded ← expectStatusOk (_root_.Http2.Frame.decodeChunk state.decoder chunk)
        readSocketFramesUntil client {
          decoder := { buffered := decoded.buffered },
          frames := state.frames.append decoded.frames
        } done

def readSocketFramesUntilWithin (client : Std.Async.TCP.Socket.Client)
    (state : SocketFrameState) (done : Array _root_.Http2.Frame -> Bool)
    (remainingMilliseconds : Nat) (message : String) : IO SocketFrameState := do
  let task ← IO.asTask (readSocketFramesUntil client state done)
  unless ← awaitTaskFinished task remainingMilliseconds do
    IO.cancel task
    throw (IO.userError message)
  match ← IO.wait task with
  | .error error => throw error
  | .ok state => pure state

structure DecodedServerHeaderBlock where
  streamId : Nat
  headers : _root_.Http2.Headers

/-- Decode server header blocks in wire order with one HPACK state, as a real
client must.  Keeping the stream id lets tests inspect trailers independently
after several calls reuse a connection. -/
def decodeServerHeaderBlocks (frames : Array _root_.Http2.Frame) :
    IO (Array DecodedServerHeaderBlock) := do
  let mut hpack : _root_.Http2.Hpack.State := {}
  let mut blocks := #[]
  let mut payload := ByteArray.empty
  let mut streamId? : Option Nat := none
  for frame in frames do
    match streamId? with
    | some streamId =>
        payload := payload.append frame.payload
        if _root_.Http2.FrameFlag.has frame.header.flags _root_.Http2.FrameFlag.endHeaders then
          let decoded ← expectStatusOk (_root_.Http2.Hpack.decodeHeaderBlock hpack payload)
          hpack := decoded.state
          blocks := blocks.push { streamId := streamId, headers := decoded.headers }
          payload := ByteArray.empty
          streamId? := none
    | none =>
        if frame.header.frameType == _root_.Http2.FrameType.headers then
          if _root_.Http2.FrameFlag.has frame.header.flags _root_.Http2.FrameFlag.endHeaders then
            let decoded ← expectStatusOk (_root_.Http2.Hpack.decodeHeaderBlock hpack frame.payload)
            hpack := decoded.state
            blocks := blocks.push {
              streamId := frame.header.streamId,
              headers := decoded.headers
            }
          else
            payload := frame.payload
            streamId? := some frame.header.streamId
  expect streamId?.isNone "server left an incomplete HPACK response header block"
  pure blocks

def grpcStatusForStream? (blocks : Array DecodedServerHeaderBlock) (streamId : Nat) :
    Option String :=
  blocks.findSome? fun block =>
    if block.streamId == streamId then _root_.Http2.Headers.get? block.headers "grpc-status" else none

/-- Aggregate request limits are enforced incrementally. An oversized framed
message is rejected as soon as its DATA arrives, without waiting for
END_STREAM, retaining the request, invoking the handler, or returning stream
receive credit that could let the peer continue an unbounded upload. -/
def testAggregateRequestLimitBeforeEndStream : IO Unit := do
  let handlerInvoked ← IO.mkRef false
  let registry ← IO.ofExcept <| Registry.empty
    |>.withMaxReceiveMessageSize 8
    |>.registerUnary echoMethod (fun request => do
      handlerInvoked.set true
      pure { metadata := _root_.Http2.Headers.empty, data := request.data, status := Status.ok })
  let headerBlock ← encodedRequestHeaderBlock
  let headersWire ← frameWire _root_.Http2.FrameType.headers
    _root_.Http2.FrameFlag.endHeaders 1 headerBlock
  let (stateMutex, emittedRef) ← sharedConnection
  let emit (frames : Array _root_.Http2.Frame) : IO Unit :=
    emittedRef.modify fun out => out.append frames
  match ← Std.Async.Async.block <|
      Grpc.Http2.Connection.processBytesSharedWithOwned registry stateMutex headersWire emit with
  | .error error => throw (IO.userError error.message)
  | .ok () => pure ()
  emittedRef.set #[]

  let oversizedBody := grpcMessageBytes (repeatByte 9 0xa5)
  let dataWire ← frameWire _root_.Http2.FrameType.data 0 1 oversizedBody
  match ← Std.Async.Async.block <|
      Grpc.Http2.Connection.processBytesSharedWithOwned registry stateMutex dataWire emit with
  | .error error => throw (IO.userError error.message)
  | .ok () => pure ()

  let emitted ← emittedRef.get
  let blocks ← decodeServerHeaderBlocks emitted
  expectEq (grpcStatusForStream? blocks 1) (some "8")
    "oversized aggregate DATA should return RESOURCE_EXHAUSTED before END_STREAM"
  let reset ← match emitted.find? fun frame =>
      frame.header.streamId == 1 && frame.header.frameType == .rstStream with
    | some frame => pure frame
    | none => throw (IO.userError "oversized aggregate DATA should reset its stream")
  expectEq (← expectStatusOk (_root_.Http2.RstStream.decode reset))
    _root_.Http2.ErrorCode.enhanceYourCalm
    "oversized aggregate DATA should use ENHANCE_YOUR_CALM"
  expect (!emitted.any fun frame =>
      frame.header.streamId == 1 && frame.header.frameType == .windowUpdate)
    "rejected aggregate DATA must not replenish stream receive credit"
  expect (!(← handlerInvoked.get))
    "oversized aggregate DATA must not invoke the unary handler"
  let state ← stateMutex.atomically get
  expect (!state.streams.any fun stream => stream.streamId == 1)
    "oversized aggregate DATA must release its retained request body"

def gzipRequestHeadersForPath (path : String) : _root_.Http2.Headers :=
  (requestHeadersForPath path).insert "grpc-encoding" "gzip"

def compressedMessageWire (size : Nat) : IO ByteArray := do
  let message := Message.gzipped (repeatByte size 0x41)
  expect (message.compressed == .compressed)
    "compressed-memory regression payload must actually use gzip"
  expectStatusOk message.encode

def expectResourceExhaustedReset (frames : Array _root_.Http2.Frame)
    (label : String) : IO Unit := do
  let blocks ← decodeServerHeaderBlocks frames
  expectEq (grpcStatusForStream? blocks 1) (some "8")
    s!"{label}: expected RESOURCE_EXHAUSTED"
  let reset ← match frames.find? fun frame =>
      frame.header.streamId == 1 && frame.header.frameType == .rstStream with
    | some frame => pure frame
    | none => throw (IO.userError s!"{label}: expected RST_STREAM")
  expectEq (← expectStatusOk (_root_.Http2.RstStream.decode reset))
    _root_.Http2.ErrorCode.enhanceYourCalm
    s!"{label}: expected ENHANCE_YOUR_CALM"

/-- The retained decoded bound admits one exact-limit message, but rejects a
small compressed aggregate whose normalized messages cumulatively exceed it. -/
def testAggregateDecodedRetentionBound : IO Unit := do
  let decodedLimit := 2048
  let exactWire ← compressedMessageWire decodedLimit
  let exact ← expectStatusOk (Message.decompressBody true (some decodedLimit) exactWire)
  expectEq exact.size (Message.prefixLength + decodedLimit)
    "exact decoded aggregate limit should be admitted"

  let handlerInvoked ← IO.mkRef false
  let registry ← IO.ofExcept <| Registry.empty
    |>.withMaxReceiveMessageSize decodedLimit
    |>.registerUnary echoMethod (fun request => do
      handlerInvoked.set true
      pure { metadata := _root_.Http2.Headers.empty, data := request.data, status := Status.ok })
  let encodedHeaders ← expectStatusOk <| _root_.Http2.Hpack.encodeHeaderBlock {}
    (gzipRequestHeadersForPath "/lean.example.proto.NoteService/Echo")
  let headersWire ← frameWire _root_.Http2.FrameType.headers
    _root_.Http2.FrameFlag.endHeaders 1 encodedHeaders.1
  let (stateMutex, emittedRef) ← sharedConnection
  let emit (frames : Array _root_.Http2.Frame) : IO Unit :=
    emittedRef.modify fun out => out.append frames
  match ← Std.Async.Async.block <|
      Grpc.Http2.Connection.processBytesSharedWithOwned registry stateMutex headersWire emit with
  | .error error => throw (IO.userError error.message)
  | .ok () => pure ()
  emittedRef.set #[]
  let first ← compressedMessageWire 1200
  let second ← compressedMessageWire 1200
  let dataWire ← frameWire _root_.Http2.FrameType.data 0 1 (first.append second)
  match ← Std.Async.Async.block <|
      Grpc.Http2.Connection.processBytesSharedWithOwned registry stateMutex dataWire emit with
  | .error error => throw (IO.userError error.message)
  | .ok () => pure ()
  expectResourceExhaustedReset (← emittedRef.get) "aggregate gzip expansion"
  expect (!(← handlerInvoked.get))
    "aggregate gzip expansion must be rejected before handler invocation"

/-- A batch of individually valid gzip messages cannot multiply the memory
retained in a live request-stream producer beyond the configured total. -/
def testStreamingDecodedRetentionBound : IO Unit := do
  let decodedLimit := 2048
  let method : MethodName := {
    service := "lean.example.proto.NoteService"
    method := "Collect"
  }
  let registry ← IO.ofExcept <| Registry.empty
    |>.withMaxReceiveMessageSize decodedLimit
    |>.registerClientStreaming method (fun request => do
      let messages ← request.messages.collect
      pure {
        metadata := _root_.Http2.Headers.empty
        data := (toString messages.size).toUTF8
        status := Status.ok
      })
  let encodedHeaders ← expectStatusOk <| _root_.Http2.Hpack.encodeHeaderBlock {}
    (gzipRequestHeadersForPath method.path)
  let headersWire ← frameWire _root_.Http2.FrameType.headers
    _root_.Http2.FrameFlag.endHeaders 1 encodedHeaders.1
  let (stateMutex, emittedRef) ← sharedConnection
  let emit (frames : Array _root_.Http2.Frame) : IO Unit :=
    emittedRef.modify fun out => out.append frames
  match ← Std.Async.Async.block <|
      Grpc.Http2.Connection.processBytesSharedWithOwned registry stateMutex headersWire emit with
  | .error error => throw (IO.userError error.message)
  | .ok () => pure ()
  emittedRef.set #[]
  let first ← compressedMessageWire 1200
  let second ← compressedMessageWire 1200
  let dataWire ← frameWire _root_.Http2.FrameType.data 0 1 (first.append second)
  match ← Std.Async.Async.block <|
      Grpc.Http2.Connection.processBytesSharedWithOwned registry stateMutex dataWire emit with
  | .error error => throw (IO.userError error.message)
  | .ok () => pure ()
  expectResourceExhaustedReset (← emittedRef.get) "streaming gzip expansion"
  let state ← stateMutex.atomically get
  expect state.activeRequestStreams.isEmpty
    "streaming gzip expansion must release its producer accounting"
  expect (← awaitNoActiveDispatches stateMutex 5000)
    "streaming gzip expansion must cancel and join its handler"

/-- Even if a peer offers a larger table, individual response fields must
remain independent of dynamic entries in previous header blocks. -/
def testResponseHpackWithoutDynamicEntries : IO Unit := do
  let (stateMutex, emittedRef) ← sharedConnection
  let emit (frames : Array _root_.Http2.Frame) : IO Unit :=
    emittedRef.modify fun out => out.append frames
  let settings ← expectStatusOk <| _root_.Http2.Settings.frame #[{
    id := .headerTableSize
    value := 8192
  }]
  let wire ← expectStatusOk (_root_.Http2.Frame.encode settings)
  match ← Std.Async.Async.block <|
      Grpc.Http2.Connection.processBytesSharedWithOwned Registry.empty stateMutex wire emit with
  | .error error => throw (IO.userError error.message)
  | .ok () => pure ()
  let state ← stateMutex.atomically get
  expect (state.protocol.hpackEncode.maxSize == 0 &&
      state.protocol.hpackEncode.dynamic.isEmpty)
    "peer SETTINGS must not re-enable the concurrent response encoder table"
  let firstHeaders := _root_.Http2.Headers.empty
    |>.insert ":status" "200"
    |>.insert "content-type" "application/grpc"
    |>.insert "x-response" "first"
  let secondHeaders := _root_.Http2.Headers.empty
    |>.insert ":status" "200"
    |>.insert "content-type" "application/grpc"
    |>.insert "x-response" "second"
  let (firstBlock, afterFirst) ← expectStatusOk <|
    _root_.Http2.Hpack.encodeHeaderBlock state.protocol.hpackEncode firstHeaders
  expect afterFirst.canReuseHeaderBlock
    "the first post-SETTINGS block must settle the zero-table size update"
  let (secondBlock, _) ← expectStatusOk <|
    _root_.Http2.Hpack.encodeHeaderBlock afterFirst secondHeaders
  let decodedSecond ← expectStatusOk <| _root_.Http2.Hpack.decodeHeaderBlock {} secondBlock
  let decodedFirst ← expectStatusOk <| _root_.Http2.Hpack.decodeHeaderBlock {} firstBlock
  expectEq (_root_.Http2.Headers.get? decodedSecond.headers "x-response") (some "second")
    "later concurrent HPACK block must decode before the earlier block"
  expectEq (_root_.Http2.Headers.get? decodedFirst.headers "x-response") (some "first")
    "earlier concurrent HPACK block must remain independently decodable"

def streamEnded (streamId : Nat) (frames : Array _root_.Http2.Frame) : Bool :=
  frames.any fun frame =>
    frame.header.streamId == streamId
      && _root_.Http2.FrameFlag.has frame.header.flags _root_.Http2.FrameFlag.endStream

def responseBodyForStream (frames : Array _root_.Http2.Frame) (streamId : Nat) : ByteArray :=
  frames.foldl (init := ByteArray.empty) fun body frame =>
    if frame.header.streamId == streamId && frame.header.frameType == _root_.Http2.FrameType.data then
      body.append frame.payload
    else
      body

/-- A complete, authorized header block with an incomplete body must not rely
on socket activity for deadline delivery. Authorization on another stream
can suspend without delaying the pending deadline or the reader. -/
def testPendingBodyDeadlineIndependentOfBlockedAuthorization : IO Unit := do
  let authorizationBlocked ← IO.mkRef false
  let releaseAuthorization ← IO.mkRef false
  let registry ← IO.ofExcept <| Registry.empty.registerUnary echoMethod fun request => do
      pure { metadata := _root_.Http2.Headers.empty, data := request.data, status := Status.ok }
  let registry := registry.withRequestHeaderAuthorizer (fun entry context => do
      let metadata := context.metadata
      if _root_.Http2.Headers.get? metadata "authorization" == some "block" then
        authorizationBlocked.set true
        while !(← releaseAuthorization.get) do
          context.sleep 1
      pure (.accept entry.handler))

  let scheduler ← Grpc.Http2.Connection.DeadlineScheduler.new
  let initial := Grpc.Http2.Connection.initialState
  let stateMutex ← Std.Mutex.new {
    initial with
    protocol := {
      initial.protocol with
      prefaceReceived := true
      receivedSettings := true
    }
    deadlineScheduler := some scheduler
  }
  let emittedRef ← IO.mkRef (#[] : Array _root_.Http2.Frame)
  let deadlineEmitted ← IO.mkRef false
  let emit (frames : Array _root_.Http2.Frame) : IO Unit := do
    if frames.any fun frame =>
        frame.header.streamId == 1
          && frame.header.frameType == _root_.Http2.FrameType.headers
          && _root_.Http2.FrameFlag.has frame.header.flags _root_.Http2.FrameFlag.endStream then
      deadlineEmitted.set true
    emittedRef.modify fun emitted => emitted.append frames

  let timedHeaders := requestHeaders
    |>.insert "authorization" "allow"
    |>.insert "grpc-timeout" "250m"
  let timedBlock ← expectStatusOk (_root_.Http2.Hpack.encodeHeaderBlock {} timedHeaders)
  let timedWire ← frameWire _root_.Http2.FrameType.headers _root_.Http2.FrameFlag.endHeaders
    1 timedBlock.1
  match ← Std.Async.Async.block <| Grpc.Http2.Connection.processBytesSharedWithOwned registry stateMutex timedWire emit with
  | .error status =>
      discard <| Std.Async.Async.block <| Grpc.Http2.Connection.cancelActiveSharedOwned stateMutex
      throw (IO.userError status.message)
  | .ok () => pure ()
  for _ in [:1000] do
    if (← stateMutex.atomically get).streams.any (·.authorization.isSome) then break
    IO.sleep 1
  let pendingState ← stateMutex.atomically get
  let some committed := pendingState.streams[0]?.bind (·.authorization)
    | throw (IO.userError "pending body lost its authorization")
  expectEq (← scheduler.registrationCount) 1
    "the pending request should have a single deadline registration"

  let blockedHeaders := requestHeaders.insert "authorization" "block"
  let blockedBlock ← expectStatusOk
    (_root_.Http2.Hpack.encodeHeaderBlock timedBlock.2 blockedHeaders)
  let blockedWire ← frameWire _root_.Http2.FrameType.headers _root_.Http2.FrameFlag.endHeaders
    3 blockedBlock.1
  let processing ← Std.Async.Async.toIO <|
    Grpc.Http2.Connection.processBytesSharedWithOwned registry stateMutex blockedWire emit
  try
    unless ← awaitFlag authorizationBlocked 1000 do
      throw (IO.userError "second stream did not enter its blocking authorizer")
    unless ← awaitFlag deadlineEmitted 2000 do
      throw (IO.userError
        "pending-body deadline was delayed by another stream's blocking authorizer")
    expectEq (← committed.context.request.cancellation.wait.block) CancellationReason.deadline
      "authorization signal did not expire with the incomplete request"
    expect (← awaitTaskFinished processing 1000)
      "the reader stalled behind a suspended authorizer"
    expect (!(← releaseAuthorization.get)) "the other stream's authorizer escaped its gate"
    let blocks ← decodeServerHeaderBlocks (← emittedRef.get)
    expectEq (grpcStatusForStream? blocks 1) (some "4")
      "pending-body timer should emit DEADLINE_EXCEEDED"
    releaseAuthorization.set true
    match processing.get with
    | .error error => throw error
    | .ok (.error status) => throw (IO.userError status.message)
    | .ok (.ok ()) => pure ()
  catch error =>
    releaseAuthorization.set true
    IO.cancel processing
    discard <| Std.Async.Async.block <| Grpc.Http2.Connection.cancelActiveSharedOwned stateMutex
    throw error
  discard <| Std.Async.Async.block <| Grpc.Http2.Connection.cancelActiveSharedOwned stateMutex

/-- The active-handler deadline path must terminate only the expired RPC, not
its managed h2c connection.  The first complete request enters a sleeping
handler and returns status 4; the same socket then completes an untimed call. -/
def testManagedH2CDeadlineThenConnectionReuse : IO Unit := do
  let slowPayload := ByteArray.mk #[1, 1, 2, 3, 5]
  let fastPayload := ByteArray.mk #[8, 13, 21]
  let slowStarted ← IO.mkRef false
  let slowFinishedNaturally ← IO.mkRef false
  let fastHandled ← IO.mkRef false
  let registry ← IO.ofExcept <| Registry.empty.registerUnary echoMethod fun request => do
    if request.data == slowPayload then
      slowStarted.set true
      request.toRequestContext.sleep 2000
      slowFinishedNaturally.set true
    else if request.data == fastPayload then
      fastHandled.set true
    pure { metadata := _root_.Http2.Headers.empty, data := request.data, status := Status.ok }

  let server ← Grpc.Server.serve registry { address := Grpc.Server.loopback 0 }
  let client ← Std.Async.TCP.Socket.Client.mk
  (client.connect server.localAddress).block
  client.noDelay

  let settings ← clientSettingsWire
  let timedHeaders := requestHeaders.insert "grpc-timeout" "250m"
  let timedBlock ← expectStatusOk (_root_.Http2.Hpack.encodeHeaderBlock {} timedHeaders)
  let timedHeadersWire ← frameWire _root_.Http2.FrameType.headers _root_.Http2.FrameFlag.endHeaders
    1 timedBlock.1
  let timedDataWire ← frameWire _root_.Http2.FrameType.data _root_.Http2.FrameFlag.endStream
    1 (grpcMessageBytes slowPayload)
  (client.send (_root_.Http2.connectionPreface
    |>.append settings
    |>.append timedHeadersWire
    |>.append timedDataWire)).block

  let afterDeadline ← readSocketFramesUntilWithin client {} (streamEnded 1) 5000
    "managed h2c handler did not return its deadline status"
  expect (← slowStarted.get)
    "timed managed h2c handler should start before its deadline"
  expect (!(← slowFinishedNaturally.get))
    "managed deadline response must arrive before the sleeping handler finishes naturally"
  let deadlineBlocks ← decodeServerHeaderBlocks afterDeadline.frames
  expectEq (grpcStatusForStream? deadlineBlocks 1) (some "4")
    "sleeping managed h2c handler should return DEADLINE_EXCEEDED"
  expect (!afterDeadline.frames.any fun frame =>
      frame.header.streamId == 1 && frame.header.frameType == _root_.Http2.FrameType.data)
    "expired unary handler must not emit its late response DATA"

  let fastBlock ← expectStatusOk (_root_.Http2.Hpack.encodeHeaderBlock timedBlock.2 requestHeaders)
  let fastHeadersWire ← frameWire _root_.Http2.FrameType.headers _root_.Http2.FrameFlag.endHeaders
    3 fastBlock.1
  let fastDataWire ← frameWire _root_.Http2.FrameType.data _root_.Http2.FrameFlag.endStream
    3 (grpcMessageBytes fastPayload)
  (client.send (fastHeadersWire.append fastDataWire)).block

  let afterReuse ← readSocketFramesUntilWithin client afterDeadline (streamEnded 3) 5000
    "managed h2c connection did not serve a request after handler deadline"
  let allBlocks ← decodeServerHeaderBlocks afterReuse.frames
  expectEq (grpcStatusForStream? allBlocks 3) (some "0")
    "post-deadline request on the same connection should succeed"
  let responseBody := responseBodyForStream afterReuse.frames 3
  let responseMessages ← expectStatusOk (Message.decodeAll responseBody)
  expectEq responseMessages.size 1
    "post-deadline request should return exactly one response message"
  expectEq responseMessages[0]!.data fastPayload
    "post-deadline request should echo its payload"
  expect (← fastHandled.get)
    "post-deadline request should invoke its handler"

  Grpc.Server.shutdown server
  Grpc.Server.wait server
  (client.shutdown).block

/-- _root_.Http2.Header authorization consumes the same absolute budget as body and handler
work.  Expiring a custom authorizer must reject only that RPC, suppress its
handler, and leave the managed h2c connection usable by an untimed call. -/
def testManagedH2CAuthorizerDeadlineThenConnectionReuse : IO Unit := do
  let slowPayload := ByteArray.mk #[34, 55, 89]
  let fastPayload := ByteArray.mk #[144, 233]
  let authorizerStarted ← IO.mkRef false
  let authorizerFinishedNaturally ← IO.mkRef false
  let fastAuthorized ← IO.mkRef false
  let slowHandlerInvoked ← IO.mkRef false
  let fastHandlerInvoked ← IO.mkRef false
  let registry ← IO.ofExcept <| Registry.empty.registerUnary echoMethod fun request => do
      if request.data == slowPayload then
        slowHandlerInvoked.set true
      else if request.data == fastPayload then
        fastHandlerInvoked.set true
      pure { metadata := _root_.Http2.Headers.empty, data := request.data, status := Status.ok }
  let registry := registry.withRequestHeaderAuthorizer (fun entry context => do
      let metadata := context.metadata
      match _root_.Http2.Headers.get? metadata "authorization" with
      | some "slow-deadline" =>
          authorizerStarted.set true
          context.sleep 2000
          authorizerFinishedNaturally.set true
          pure (.accept entry.handler)
      | _ =>
          fastAuthorized.set true
          pure (.accept entry.handler))

  let server ← Grpc.Server.serve registry { address := Grpc.Server.loopback 0 }
  let client ← Std.Async.TCP.Socket.Client.mk
  (client.connect server.localAddress).block
  client.noDelay

  let settings ← clientSettingsWire
  let timedHeaders := requestHeaders
    |>.insert "authorization" "slow-deadline"
    |>.insert "grpc-timeout" "250m"
  let timedBlock ← expectStatusOk (_root_.Http2.Hpack.encodeHeaderBlock {} timedHeaders)
  let timedHeadersWire ← frameWire _root_.Http2.FrameType.headers _root_.Http2.FrameFlag.endHeaders
    1 timedBlock.1
  let timedDataWire ← frameWire _root_.Http2.FrameType.data _root_.Http2.FrameFlag.endStream
    1 (grpcMessageBytes slowPayload)
  (client.send (_root_.Http2.connectionPreface
    |>.append settings
    |>.append timedHeadersWire
    |>.append timedDataWire)).block

  let afterDeadline ← readSocketFramesUntilWithin client {} (streamEnded 1) 5000
    "managed h2c authorizer did not return its deadline status"
  expect (← authorizerStarted.get)
    "custom authorizer should start before its request deadline"
  expect (!(← authorizerFinishedNaturally.get))
    "authorizer deadline response must arrive before the slow callback finishes naturally"
  expect (!(← slowHandlerInvoked.get))
    "an expired custom authorizer must not invoke the RPC handler"
  let deadlineBlocks ← decodeServerHeaderBlocks afterDeadline.frames
  expectEq (grpcStatusForStream? deadlineBlocks 1) (some "4")
    "expired custom authorizer should return DEADLINE_EXCEEDED"
  expect (!afterDeadline.frames.any fun frame =>
      frame.header.streamId == 1 && frame.header.frameType == _root_.Http2.FrameType.data)
    "expired custom authorizer must not emit response DATA"

  let fastHeaders := requestHeaders.insert "authorization" "allow"
  let fastBlock ← expectStatusOk (_root_.Http2.Hpack.encodeHeaderBlock timedBlock.2 fastHeaders)
  let fastHeadersWire ← frameWire _root_.Http2.FrameType.headers _root_.Http2.FrameFlag.endHeaders
    3 fastBlock.1
  let fastDataWire ← frameWire _root_.Http2.FrameType.data _root_.Http2.FrameFlag.endStream
    3 (grpcMessageBytes fastPayload)
  (client.send (fastHeadersWire.append fastDataWire)).block

  let afterReuse ← readSocketFramesUntilWithin client afterDeadline (streamEnded 3) 5000
    "managed h2c connection did not recover after authorizer deadline"
  let allBlocks ← decodeServerHeaderBlocks afterReuse.frames
  expectEq (grpcStatusForStream? allBlocks 3) (some "0")
    "untimed request after authorizer deadline should succeed"
  let responseMessages ← expectStatusOk
    (Message.decodeAll (responseBodyForStream afterReuse.frames 3))
  expectEq responseMessages.size 1
    "post-authorizer-deadline request should return one response message"
  expectEq responseMessages[0]!.data fastPayload
    "post-authorizer-deadline request should echo its payload"
  expect (← fastAuthorized.get)
    "custom authorizer should promptly allow the untimed recovery request"
  expect (← fastHandlerInvoked.get)
    "untimed recovery request should invoke its handler"

  Grpc.Server.shutdown server
  Grpc.Server.wait server
  (client.shutdown).block

/-- A peer RST is already the terminal stream signal. It cancels the in-flight
dispatch and removes stream state without echoing a second RST_STREAM after the
cancelled handler unwinds. -/
def testPeerRstCancelsDispatchWithoutEchoReset : IO Unit := do
  let registry ← IO.ofExcept <| Registry.empty.registerUnary echoMethod fun request => do
    throw (← request.toRequestContext.waitCancelled).toStatus
  let headerBlock ← encodedRequestHeaderBlock
  let headersWire ← frameWire _root_.Http2.FrameType.headers _root_.Http2.FrameFlag.endHeaders 1 headerBlock
  let body := grpcMessageBytes (repeatByte 3 5)
  let dataWire ← frameWire _root_.Http2.FrameType.data _root_.Http2.FrameFlag.endStream 1 body
  let (stateMutex, emittedRef) ← sharedConnection
  let emit (frames : Array _root_.Http2.Frame) : IO Unit :=
    emittedRef.modify fun out => out.append frames
  let wire := ((← clientSettingsWire).append headersWire).append dataWire
  match ← Std.Async.Async.block <| Grpc.Http2.Connection.processBytesSharedWithOwned registry stateMutex wire emit with
  | .error status => throw (IO.userError status.message)
  | .ok () => pure ()
  let rstFrame ← expectStatusOk (_root_.Http2.RstStream.frame 1 _root_.Http2.ErrorCode.cancel)
  let rstWire ← expectStatusOk (_root_.Http2.Frame.encode rstFrame)
  match ← Std.Async.Async.block <| Grpc.Http2.Connection.processBytesSharedWithOwned registry stateMutex rstWire emit with
  | .error status => throw (IO.userError status.message)
  | .ok () => pure ()
  let state ← stateMutex.atomically get
  expect state.activeDispatches.isEmpty
    "peer RST should remove the cancelled dispatch from connection state"
  let sawRst ← awaitFrame emittedRef _root_.Http2.FrameType.rstStream 200
  expect (!sawRst) "peer RST should not provoke a second server RST_STREAM"

/-- A timed handler observes the same reset as its owner. The long-lived
scheduler registration must disappear without waiting for the deadline. -/
def testPeerRstCancelsDeadlineHandlerWithoutEchoReset : IO Unit := do
  let sawCancellation ← IO.mkRef false
  let entered ← IO.mkRef false
  let registry ← IO.ofExcept <| Registry.empty.registerUnary echoMethod fun request => do
    entered.set true
    let reason ← request.toRequestContext.waitCancelled
    sawCancellation.set (reason == .peerReset)
    throw reason.toStatus
  let timedHeaders := requestHeaders.insert "grpc-timeout" "1H"
  let encodedHeaders ← expectStatusOk (_root_.Http2.Hpack.encodeHeaderBlock {} timedHeaders)
  let headersWire ← frameWire _root_.Http2.FrameType.headers _root_.Http2.FrameFlag.endHeaders 1 encodedHeaders.1
  let body := grpcMessageBytes (repeatByte 3 5)
  let dataWire ← frameWire _root_.Http2.FrameType.data _root_.Http2.FrameFlag.endStream 1 body
  let (stateMutex, emittedRef) ← sharedConnection
  let emit (frames : Array _root_.Http2.Frame) : IO Unit :=
    emittedRef.modify fun out => out.append frames
  let wire := ((← clientSettingsWire).append headersWire).append dataWire
  match ← Std.Async.Async.block <| Grpc.Http2.Connection.processBytesSharedWithOwned registry stateMutex wire emit with
  | .error status => throw (IO.userError status.message)
  | .ok () => pure ()
  expect (← awaitFlag entered 1000) "timed handler did not begin before reset"
  let rstFrame ← expectStatusOk (_root_.Http2.RstStream.frame 1 _root_.Http2.ErrorCode.cancel)
  let rstWire ← expectStatusOk (_root_.Http2.Frame.encode rstFrame)
  let rstTask ← Std.Async.Async.toIO <|
    Grpc.Http2.Connection.processBytesSharedWithOwned registry stateMutex rstWire emit
  unless ← awaitTaskFinished rstTask 1000 do
    IO.cancel rstTask
    throw (IO.userError "peer RST did not promptly retire a timed handler")
  match ← IO.wait rstTask with
  | .error error => throw error
  | .ok (.error status) => throw (IO.userError status.message)
  | .ok (.ok ()) => pure ()
  expect (← awaitNoActiveDispatches stateMutex 1000) "reset left cleanup running"
  expect (← sawCancellation.get)
    "timed handler did not observe peer cancellation"
  let state ← stateMutex.atomically get
  expect state.activeDispatches.isEmpty
    "peer RST should promptly remove the timed dispatch"
  let sawRst ← awaitFrame emittedRef _root_.Http2.FrameType.rstStream 200
  expect (!sawRst)
    "peer RST should not provoke a second RST_STREAM from a timed dispatch"
  discard <| Std.Async.Async.block <| Grpc.Http2.Connection.cancelActiveSharedOwned stateMutex

private def processShared (registry : Registry) (state : Std.Mutex Grpc.Http2.Connection.State)
    (emit : Array _root_.Http2.Frame → IO Unit) (wire : ByteArray) : IO Unit := do
  match ← Std.Async.Async.block <|
      Grpc.Http2.Connection.processBytesSharedWithOwned registry state wire emit with
  | .error error => throw (IO.userError error.message)
  | .ok () => pure ()

private def headersFor (streamId : Nat) (headers : _root_.Http2.Headers := requestHeaders) :
    IO ByteArray := do
  let (block, _) ← expectStatusOk <| _root_.Http2.Hpack.encodeHeaderBlock {} headers
  frameWire .headers _root_.Http2.FrameFlag.endHeaders streamId block

private def requestTrailers (streamId : Nat) : IO ByteArray :=
  frameWire .headers (_root_.Http2.FrameFlag.endHeaders ||| _root_.Http2.FrameFlag.endStream)
    streamId ByteArray.empty

private def awaitConnection (state : Std.Mutex Grpc.Http2.Connection.State)
    (ready : Grpc.Http2.Connection.State → Bool) (message : String) : IO Unit := do
  for _ in [:5000] do
    if ready (← state.atomically get) then return
    IO.sleep 1
  throw (IO.userError message)

private def joinProcess (task : Task (Except IO.Error Unit)) : IO Unit := do
  expect (← awaitTaskFinished task 5000) "frame processing did not finish after writer release"
  if let .error error ← IO.wait task then throw error

/-- Pause the first response after it consumed the mandatory table-size
update. Both streams are dispatched from one chunk, so automatic request
credit cannot get between the two handlers. Decode the actual FIFO with
the client's acknowledged SETTINGS in force. -/
private def testResponseHpackCommitOrder : IO Unit := do
  let server := Grpc.Http2.Connection.initialState
  let state ← Std.Mutex.new server
  let output ← IO.mkRef (#[] : Array _root_.Http2.Frame)
  let parked ← IO.Promise.new
  let release ← IO.Promise.new
  let emit (frames : Array _root_.Http2.Frame) : IO Unit := do
    if frames.any fun f => f.header.streamId == 1 && f.header.frameType == .headers then
      parked.resolve ()
      discard <| IO.wait release.result?
    output.modify (·.append frames)
  let registry ← IO.ofExcept <| Registry.empty.registerUnary echoMethod fun request => do
    if request.data == "second".toUTF8 then GrpcM.awaitPromise parked
    pure { data := request.data, status := Status.ok }
  let process := processShared registry state emit
  let client := _root_.Http2.Connection.initial .client { headerTableSize := 0 }
  process (← expectStatusOk <| _root_.Http2.Connection.initialWireBytes client)
  let ack ← output.swap #[]
  expect (ack.size == 1 && _root_.Http2.Settings.isAck ack[0]!) "expected SETTINGS ACK"
  let preface ← expectStatusOk <| _root_.Http2.Connection.initialWireBytes server.protocol
  let peer ← expectStatusOk <| _root_.Http2.Connection.processBytes client
    (preface.append (← expectStatusOk <| _root_.Http2.Frame.encodeBatch ack))
  expect (peer.error?.isNone && peer.state.hpackDecode.requiredMinimumSizeUpdate == some 0)
    "peer did not require the next header block to reduce the table to zero"
  let mut client := peer.state
  let mut requests := peer.outbound
  for data in ["first", "second"] do
    let (opened, id, headers) ← expectStatusOk <|
      _root_.Http2.Connection.openStream client requestHeaders
    let (sent, body) ← expectStatusOk <|
      _root_.Http2.Connection.sendData opened id (grpcMessageBytes data.toUTF8) true
    client := sent
    requests := requests ++ headers ++ body
  try
    process (← expectStatusOk <| _root_.Http2.Frame.encodeBatch requests)
    awaitConnection state (·.pendingWrites == 2) "stream 3 did not commit behind stream 1"
    expect (!(← output.get).any (·.header.frameType == .headers))
      "a response overtook the required HPACK size update"
  finally
    release.resolve ()
  expect (← awaitNoActiveDispatches state 5000) "response handlers did not retire"
  let frames ← output.get
  let headers := frames.filter (·.header.frameType == .headers)
  expectEq (headers.map (·.header.streamId)) #[1, 1, 3, 3] "HPACK commit order changed"
  expectEq headers[0]!.payload[0]? (some 0x20) "missing leading zero table-size update"
  -- Check that the old order really would violate this peer's SETTINGS.
  let .error error := _root_.Http2.Hpack.decodeHeaderBlock client.hpackDecode headers[2]!.payload
    | throw (IO.userError "peer accepted stream 3 before the required size update")
  expectEq error.code .compressionError "expected a compression error in reversed order"
  let decoded ← expectStatusOk <| _root_.Http2.Connection.processBytes client
    (← expectStatusOk <| _root_.Http2.Frame.encodeBatch frames)
  if let some error := decoded.error? then throw (IO.userError error.message)
  expect (decoded.state.hpackDecode.requiredMinimumSizeUpdate.isNone &&
      decoded.state.streams.all (·.phase == .closed) &&
      decoded.outbound.all (·.header.frameType == .windowUpdate))
    "peer rejected a response or missed its trailers"
  expectEq (responseBodyForStream frames 1) (grpcMessageBytes "first".toUTF8) "lost stream 1"
  expectEq (responseBodyForStream frames 3) (grpcMessageBytes "second".toUTF8) "lost stream 3"

/-- Leave five bytes of a six-byte response queued and stop the first DATA
byte just before writer admission. Trigger either an application abort by
exhausting the pending budget or a protocol reset by a zero window increment. -/
private def testResetAfterCommittedData (automatic : Bool) : IO Unit := do
  let (state, output) ← sharedConnection
  let producer ← expectStatusOk <| ← (MessageStream.pipe (α := ByteArray)).runBlocking
  let registry ← IO.ofExcept <| (Registry.empty.withMaxSendMessageSize 1).registerServerStreaming
    echoMethod fun _ => pure { messages := producer.stream, status := Status.ok }
  state.atomically do
    modify fun s => { s with maxPendingResponseBytes := Message.prefixLength + 1 }
  let parked ← IO.Promise.new
  let release ← IO.Promise.new
  let emit (frames : Array _root_.Http2.Frame) : IO Unit := do
    if frames.any (·.header.frameType == .data) then
      parked.resolve ()
      discard <| IO.wait release.result?
    output.modify (·.append frames)
  let process := processShared registry state emit
  let settings ← expectStatusOk <| _root_.Http2.Settings.frame #[{
    id := .initialWindowSize, value := 0 }]
  process (← expectStatusOk settings.encode)
  let data ← frameWire .data _root_.Http2.FrameFlag.endStream 1 (grpcMessageBytes .empty)
  process ((← headersFor 1).append data)
  let send := do expectStatusOk (← (producer.send "x".toUTF8).runBlocking)
  send
  let queuedBytes (s : Grpc.Http2.Connection.State) :=
    s.pendingResponses[0]?.bind (·.commands[0]?) |>.map (·.bufferedBytes)
  awaitConnection state (fun s => queuedBytes s == some 6) "first message was not queued"
  let some dispatch := (← state.atomically get).activeDispatches[0]?
    | throw (IO.userError "missing streaming dispatch")
  let update ← expectStatusOk <| _root_.Http2.WindowUpdate.frame 1 1
  let writing ← IO.asTask (process (← expectStatusOk update.encode))
  let reset ← try
    expect (← awaitTaskFinished parked.result? 5000) "one byte of credit did not produce DATA"
    expectEq (queuedBytes (← state.atomically get)) (some 5) "incorrect unsent DATA remainder"
    let reset ← if automatic then
        IO.asTask (process (← frameWire .windowUpdate 0 1 (u32be 0)))
      else IO.asTask send
    awaitConnection state (fun s => s.pendingWrites == 2 &&
        (_root_.Http2.Connection.stream? s.protocol 1).any (·.locallyReset))
      "reset did not commit behind the parked DATA"
    expect (!(← output.get).any (·.header.frameType == .rstStream)) "RST_STREAM overtook DATA"
    pure reset
  finally
    release.resolve ()
  joinProcess writing
  joinProcess reset
  expect (← awaitTaskFinished dispatch.task 5000) "reset stranded the streaming dispatch"
  let frames := (← output.get).filter (·.header.streamId == 1)
  expectEq (frames.map (·.header.frameType)) #[.headers, .data, .rstStream]
    "reset must follow the committed DATA exactly once"
  expectEq frames[1]!.payload (ByteArray.empty.push 0) "unexpected first DATA byte"
  expectEq (← expectStatusOk <| _root_.Http2.RstStream.decode frames[2]!)
    (if automatic then .protocolError else .internalError) "wrong reset path"
  let final ← state.atomically get
  expect (final.pendingResponses.isEmpty && final.pendingWrites == 0)
    "reset retained response bytes or pending writer admissions"

/-- The peer reset removes pending output before calling the stream's cancel
callback. Release an already prepared message at that exact point. -/
private def testResetBeforeDataAdmission : IO Unit := do
  let (state, output) ← sharedConnection
  let ready ← IO.Promise.new
  let release ← IO.Promise.new
  let sent ← IO.mkRef false
  let messages : MessageStream ByteArray := {
    recv? := do
      if ← sent.swap true then return none
      let data := "late".toUTF8
      ready.resolve ()
      GrpcM.awaitPromise release
      return some data
    cancel := do release.resolve ()
  }
  let registry ← IO.ofExcept <| Registry.empty.registerServerStreaming echoMethod fun _ =>
    pure { messages, status := Status.ok }
  let process := processShared registry state (fun frames => output.modify (·.append frames))
  let settings ← expectStatusOk <| _root_.Http2.Settings.frame #[{
    id := .initialWindowSize, value := 0 }]
  process (← expectStatusOk settings.encode)
  let data ← frameWire .data _root_.Http2.FrameFlag.endStream 1 (grpcMessageBytes .empty)
  process ((← headersFor 1).append data)
  expect (← awaitTaskFinished ready.result? 5000) "stream did not prepare DATA"
  expectEq (_root_.Http2.Connection.outboundCredit? (← state.atomically get).protocol 1)
    (some 0) "expected zero stream credit"
  let reset ← expectStatusOk <| _root_.Http2.RstStream.frame 1 .cancel
  process (← expectStatusOk reset.encode)
  expect (← awaitNoActiveDispatches state 5000) "reset did not finish late cleanup"
  let final ← state.atomically get
  expect final.pendingResponses.isEmpty "late DATA or trailers retained after peer reset"
  let frames := (← output.get).filter (·.header.streamId == 1)
  expectEq (frames.map (·.header.frameType)) #[.headers] "sent a frame after peer reset"
  let (protocol, _) ← expectStatusOk <| _root_.Http2.Connection.beginGoAway final.protocol
  expect (Grpc.Http2.Connection.isDrainedAfterOutboundGoAway { final with protocol })
    "peer reset with late DATA prevented graceful drain"

/-- Rejecting stream 3 flushes responses after HTTP/2 has committed the whole
chunk, but before gRPC handles the reset event for stream 1. -/
private def testResetInRejectionChunk : IO Unit := do
  let (state, output) ← sharedConnection
  let process := processShared (← IO.ofExcept echoRegistry) state (fun frames => output.modify (·.append frames))
  let settings ← expectStatusOk <| _root_.Http2.Settings.frame #[{
    id := .initialWindowSize, value := 0 }]
  process (← expectStatusOk settings.encode)
  let body := grpcMessageBytes "echo".toUTF8
  let data := fun id => frameWire .data _root_.Http2.FrameFlag.endStream id body
  process ((← headersFor 1) ++ (← data 1))
  awaitConnection state (fun s => !s.pendingResponses.isEmpty) "first echo was not queued"
  let parked ← state.atomically get
  expect (parked.activeDispatches.size == 1)
    "queued trailers must remain owned until DATA is reserved or the peer resets"
  expectEq (_root_.Http2.Connection.outboundCredit? parked.protocol 1) (some 0)
    "expected zero credit on stream 1"
  expect (parked.pendingResponses.any fun q =>
    q.streamId == 1 && q.commands[0]?.any (·.bufferedBytes == body.size))
    "stream 1 did not park its response DATA"

  let unknown ← headersFor 3 (requestHeadersForPath "/lean.example.proto.NoteService/Missing")
  let update ← expectStatusOk <| _root_.Http2.WindowUpdate.frame 1 body.size
  let reset ← expectStatusOk <| _root_.Http2.RstStream.frame 1 .cancel
  process (unknown ++ (← expectStatusOk update.encode) ++ (← expectStatusOk reset.encode))
  let frames ← output.get
  expect (← state.atomically get).pendingResponses.isEmpty "reset retained queued output"
  expect (responseBodyForStream frames 1).isEmpty "sent DATA after the reset"
  expectEq (grpcStatusForStream? (← decodeServerHeaderBlocks frames) 3)
    (some Code.unimplemented.toHeaderValue) "stream 3 did not receive UNIMPLEMENTED"
  expect (streamEnded 3 frames) "stream 3 rejection omitted END_STREAM"

  let credit ← expectStatusOk <| _root_.Http2.WindowUpdate.frame 5 body.size
  process ((← headersFor 5) ++ (← expectStatusOk credit.encode) ++ (← data 5))
  expect (← awaitNoActiveDispatches state 5000) "subsequent echo did not retire"
  let frames ← output.get
  expectEq (responseBodyForStream frames 5) body "subsequent echo lost its DATA"
  expectEq (grpcStatusForStream? (← decodeServerHeaderBlocks frames) 5) (some "0")
    "subsequent echo failed"
  expect (streamEnded 5 frames) "subsequent echo omitted END_STREAM"

/-- Stop at writer admission after the state machine has committed HEADERS.
The reader must accept the new credit without sending any part of the response
ahead of those headers. No further incoming frame may be needed to resume. -/
private def testWindowUpdateDuringResponseAdmission : IO Unit := do
  let (state, output) ← sharedConnection
  let parked ← IO.mkRef false
  let release ← IO.mkRef false
  let emit (frames : Array _root_.Http2.Frame) : IO Unit := do
    if frames.any fun frame => frame.header.streamId == 1 && frame.header.frameType == .headers
        && !_root_.Http2.FrameFlag.has frame.header.flags _root_.Http2.FrameFlag.endStream then
      parked.set true
      while !(← release.get) do IO.sleep 1
    output.modify (·.append frames)
  let process := processShared (← IO.ofExcept echoRegistry) state emit
  let settings ← expectStatusOk <| _root_.Http2.Settings.frame #[{
    id := .initialWindowSize, value := 0 }]
  process (← expectStatusOk settings.encode)
  let body := grpcMessageBytes "ordered".toUTF8
  let data ← frameWire .data _root_.Http2.FrameFlag.endStream 1 body
  let writing ← try
    process ((← headersFor 1).append data)
    expect (← awaitFlag parked 5000) "response headers did not reach admission"
    expect (!(← state.atomically get).pendingResponses.isEmpty)
      "zero credit must leave response DATA queued"
    let update ← expectStatusOk <| _root_.Http2.WindowUpdate.frame 1 body.size
    let writing ← IO.asTask (process (← expectStatusOk update.encode))
    awaitConnection state (·.pendingWrites == 2) "WINDOW_UPDATE did not commit DATA"
    expect (!(← output.get).any fun frame => frame.header.streamId == 1)
      "WINDOW_UPDATE overtook parked response headers"
    pure writing
  finally
    release.set true
  joinProcess writing
  expect (← awaitNoActiveDispatches state 5000) "ordered response did not retire"
  let frames := (← output.get).filter (·.header.streamId == 1)
  expectEq (frames.map (·.header.frameType)) #[.headers, .data, .headers]
    "response must reach the writer in HEADERS, DATA, trailers order"
  expectEq (responseBodyForStream frames 1) body "ordered response DATA was lost"
  expect (streamEnded 1 frames) "ordered response omitted END_STREAM"
  expectEq (grpcStatusForStream? (← decodeServerHeaderBlocks frames) 1) (some "0")
    "ordered response lost its successful trailers"

/-- Long deadlines keep stale callbacks observable until the test inspects
the scheduler. Check that the callback exists first, then check each exit. -/
private def testPendingBodyDeadlineRemoval : IO Unit := do
  let (state, output) ← sharedConnection
  let scheduler ← Grpc.Http2.Connection.DeadlineScheduler.new
  state.atomically do modify fun state => { state with deadlineScheduler := some scheduler }
  let process := processShared (← IO.ofExcept echoRegistry) state (fun frames => output.modify (·.append frames))
  let headers := requestHeaders.insert "grpc-timeout" "1H"
  try
    for streamId in [1, 3, 5, 7] do
      process (← headersFor streamId headers)
      expectEq (← scheduler.registrationCount) 1 "pending body deadline was not registered"
      if streamId == 1 then
        process (← frameWire .data _root_.Http2.FrameFlag.endStream streamId
          (grpcMessageBytes "complete".toUTF8))
      else if streamId == 3 then
        let reset ← expectStatusOk <| _root_.Http2.RstStream.frame streamId .cancel
        process (← expectStatusOk reset.encode)
      else if streamId == 5 then
        process (← frameWire .data 0 streamId (grpcMessageBytes "trailers".toUTF8))
        process (← requestTrailers streamId)
      else
        -- A zero stream window increment causes a stream-scoped protocol error.
        process (← frameWire .windowUpdate 0 streamId (u32be 0))
      expect (← awaitNoActiveDispatches state 5000) "timed request did not retire"
      expectEq (← scheduler.registrationCount) 0
        s!"stream {streamId} retained a deadline registration"
    let blocks ← decodeServerHeaderBlocks (← output.get)
    for streamId in [1, 5] do
      expectEq (grpcStatusForStream? blocks streamId) (some "0") "timed unary request failed"
    expect ((← state.atomically get).streams.isEmpty) "pending stream retained after reset"
  finally
    discard <| Std.Async.Async.block <| Grpc.Http2.Connection.cancelActiveSharedOwned state

private def testLazyAuthorizationScheduler : IO Unit := do
  let (state, output) ← sharedConnection
  let entered ← IO.mkRef false
  let sawCancel ← IO.mkRef false
  let registry := (← IO.ofExcept echoRegistry).withRequestHeaderAuthorizer fun entry ctx => do
    entered.set true
    sawCancel.set ((← ctx.waitCancelled) == .deadline)
    pure (.accept entry.handler)
  let wire ← headersFor 1 (requestHeaders.insert "grpc-timeout" "250m")
  try
    processShared registry state (fun frames => output.modify (·.append frames)) wire
    expect (← awaitFlag entered 5000) "authorizer was never entered"
    expect (← awaitFlag sawCancel 5000) "lazy scheduler did not cancel authorization"
    expect (← awaitNoActiveDispatches state 5000) "authorization cleanup was not joined"
    let some scheduler := (← state.atomically get).deadlineScheduler
      | throw (IO.userError "the first timed call did not install the scheduler")
    expectEq (← scheduler.registrationCount) 0 "expired registration was retained"
    expectEq (grpcStatusForStream? (← decodeServerHeaderBlocks (← output.get)) 1) (some "4")
      "authorization deadline must produce DEADLINE_EXCEEDED"
  finally
    discard <| Std.Async.Async.block <| Grpc.Http2.Connection.cancelActiveSharedOwned state

/-- Keep a streaming handler alive after cancelling only its own request
input. A second, overlapping RPC must still accept DATA and finish normally. -/
private def testRequestStreamCancellationIsolation : IO Unit := do
  let (state, output) ← sharedConnection
  let cancelled ← IO.mkRef false
  let release ← IO.mkRef false
  let method := { echoMethod with method := "Collect" }
  let registry ← IO.ofExcept <| (← IO.ofExcept echoRegistry).registerClientStreaming method fun request => do
    request.messages.cancel
    cancelled.set true
    while !(← release.get) do request.toRequestContext.sleep 1
    pure { metadata := {}, data := "done".toUTF8, status := Status.ok }
  let process := processShared registry state (fun frames => output.modify (·.append frames))
  let body := grpcMessageBytes "other stream".toUTF8
  try
    process (← headersFor 1 (gzipRequestHeadersForPath method.path))
    process (← headersFor 3)
    expect (← awaitFlag cancelled 5000) "streaming handler never cancelled request input"
    process (← frameWire .data 0 1 (grpcMessageBytes "discard".toUTF8))
    process (← frameWire .data _root_.Http2.FrameFlag.endStream 1
      (grpcMessageBytes "discard again".toUTF8))
    process (← frameWire .data _root_.Http2.FrameFlag.endStream 3 body)
    for _ in [:5000] do
      if streamEnded 3 (← output.get) then break
      IO.sleep 1
    let frames ← output.get
    expect (streamEnded 3 frames) "unrelated unary response stalled behind cancelled input"
    expectEq (responseBodyForStream frames 3) body "unrelated stream lost its response"
    expectEq (grpcStatusForStream? (← decodeServerHeaderBlocks frames) 3) (some "0")
      "cancelling input on stream 1 failed the RPC on stream 3"
    expect (!(← state.atomically get).closing) "one cancelled input closed the connection"
  finally
    release.set true
  expect (← awaitNoActiveDispatches state 5000) "input cancellation retained a dispatch"

private def testStreamingRequestTrailers : IO Unit := do
  let (state, output) ← sharedConnection
  let registry ← IO.ofExcept <| Registry.empty.registerClientStreaming echoMethod fun request => do
    let messages ← request.messages.collect
    pure { metadata := {}, data := (toString messages.size).toUTF8, status := Status.ok }
  let process := processShared registry state (fun frames => output.modify (·.append frames))
  for streamId in [1, 3] do
    process (← headersFor streamId)
    let body := if streamId == 1 then ByteArray.mk #[0, 0, 0, 0, 1]
      else grpcMessageBytes "a".toUTF8
    process (← frameWire .data 0 streamId body)
    process (← requestTrailers streamId)
    expect (← awaitNoActiveDispatches state 5000) "trailers did not settle streaming request"
  let frames ← output.get
  let blocks ← decodeServerHeaderBlocks frames
  expectEq (grpcStatusForStream? blocks 1) (some Code.internal.toHeaderValue)
    "request trailers masked a missing message byte"
  expect (responseBodyForStream frames 1).isEmpty "truncated stream produced successful DATA"
  expectEq (grpcStatusForStream? blocks 3) (some "0") "valid request trailers were rejected"
  expectEq (responseBodyForStream frames 3) (grpcMessageBytes "1".toUTF8)
    "valid streaming request did not deliver its complete message"

/-- Exceed the h2c byte budget from a detached handler exactly while the
call task is inside an untimed authorizer for another stream. -/
private def testPlaintextWriterOverflow : IO Unit := do
  let entered ← IO.mkRef false
  let release ← IO.mkRef false
  let sawCancel ← IO.mkRef false
  let registry ← IO.ofExcept <| Registry.empty.registerUnary echoMethod fun request => do
      while !(← entered.get) && !(← release.get) do request.toRequestContext.sleep 1
      pure { metadata := {}, data := repeatByte 4096 42, status := Status.ok }
  let registry := registry.withRequestHeaderAuthorizer (fun entry context => do
      let metadata := context.metadata
      if metadata.get? "authorization" == some "block" then
        entered.set true
        sawCancel.set ((← context.waitCancelled) == .disconnected)
      pure (.accept entry.handler))
  let server ← Grpc.Server.serve registry {
    address := Grpc.Server.loopback 0
    writerLimits := { maxBytes := 512 }
  }
  let client ← Std.Async.TCP.Socket.Client.mk
  try
    (client.connect server.localAddress).block
    let wire := _root_.Http2.connectionPreface
      |>.append (← clientSettingsWire)
      |>.append (← headersFor 1)
      |>.append (← frameWire .data _root_.Http2.FrameFlag.endStream 1 (grpcMessageBytes "a".toUTF8))
      |>.append (← headersFor 3 (requestHeaders.insert "authorization" "block"))
    (client.send wire).block
    expect (← awaitFlag entered 5000) "untimed authorizer did not enter before overflow"
    expect (← awaitFlag sawCancel 5000) "writer overflow stranded the untimed authorizer"
    for _ in [:5000] do
      if !(← Grpc.Server.closedConnections server).isEmpty then break
      IO.sleep 1
    let [closed] := (← Grpc.Server.closedConnections server).toList
      | throw (IO.userError "writer overflow failed to retire the connection")
    let .transportError message := closed.cause
      | throw (IO.userError s!"writer overflow misattributed to {closed.cause.describe}")
    expect (message.contains "writer queue capacity exceeded")
      "transport failure lost the queue admission cause"
  finally
    release.set true
    try client.shutdown.block catch _ => pure ()
    Grpc.Server.shutdown server
    Grpc.Server.wait server

/-- Advancing the lifecycle on enqueue would incorrectly publish OK at zero
credit, or allow DEADLINE_EXCEEDED between a prefix and its payload. -/
private def testExpiryAtStreamWindow (credit : Nat) : IO Unit := do
  let (state, output) ← sharedConnection
  -- Exercise both the first message and the boundary after an already
  -- committed message. Each test message has a five-byte prefix and one byte.
  let prior := credit ≥ 6
  let remaining := if prior then credit - 6 else credit
  let signal ← IO.mkRef (none : Option CancellationSignal)
  let cancelled ← IO.mkRef 0
  let registry ← IO.ofExcept <| Registry.empty.registerServerStreaming echoMethod fun request => do
    signal.set (some request.cancellation)
    let stream ← MessageStream.ofArray
      (if prior then #["y".toUTF8, "x".toUTF8] else #["x".toUTF8])
    let messages := { stream with cancel := do
      cancelled.modify (· + 1)
      stream.cancel }
    return { messages, status := Status.ok }
  let process := processShared registry state (fun frames => output.modify (· ++ frames))
  try
    let settings ← expectStatusOk <| _root_.Http2.Settings.frame #[{
      id := .initialWindowSize, value := credit }]
    process (← expectStatusOk settings.encode)
    let headers ← headersFor 1 (requestHeaders.insert "grpc-timeout" "300m")
    let data ← frameWire .data _root_.Http2.FrameFlag.endStream 1 (grpcMessageBytes .empty)
    process (headers ++ data)
    awaitConnection state (fun s => s.pendingResponses.any (fun q =>
      q.commands.size == 2 && q.commands[0]?.any (·.bufferedBytes == 6 - remaining)))
      "queued DATA and trailers were not retained until credit"
    expect (← awaitNoActiveDispatches state 5000) "deadline did not release the blocked send"
    let some observed ← signal.get | throw (IO.userError "missing call signal")
    expectEq (← observed.reason?) (some .deadline) "blocked output did not expire the call"
    let frames := (← output.get).filter (·.header.streamId == 1)
    let prefixFrames := if prior then #[_root_.Http2.FrameType.headers, .data] else #[.headers]
    if prior then
      expectEq frames[1]!.payload (grpcMessageBytes "y".toUTF8)
        "expiry lost a complete earlier message"
    if remaining == 0 then
      expectEq (frames.map (·.header.frameType)) (prefixFrames.push .headers)
        "uncommitted DATA must be dropped before deadline trailers"
      let blocks ← decodeServerHeaderBlocks frames
      expectEq (grpcStatusForStream? blocks 1) (some "4") "wrong deadline status"
      expect (blocks[1]?.all (fun b => (b.headers.get? ":status").isNone))
        "deadline trailers repeated :status"
    else
      expectEq (frames.map (·.header.frameType)) (prefixFrames ++ #[.data, .rstStream])
        "deadline trailers interleaved with partial DATA"
      expectEq (← expectStatusOk <| _root_.Http2.RstStream.decode frames.back!) .cancel
        "expiry after partial DATA must send CANCEL"
      expectEq frames[prefixFrames.size]!.payload
        ((grpcMessageBytes "x".toUTF8).extract 0 remaining) "incorrect reserved prefix"
    expectEq (← cancelled.get) 1 "blocked output lost its stream cleanup after EOF"
    let retired ← state.atomically get
    expect (retired.pendingResponses.isEmpty && retired.retiringTasksStarted == 1)
      "expired output lost its external cleanup or retained DATA"
  finally
    discard <| (Grpc.Http2.Connection.cancelActiveSharedOwned state).block

/-- The deadline owner must still join a suspended receive if the writer
and the stream cancellation callback both fail during retirement. -/
private def testFailedDeadlineRetirement : IO Unit := do
  let (state, _) ← sharedConnection
  let started ← IO.mkRef false
  let release ← IO.Promise.new
  let cancellations ← IO.mkRef 0
  let failed ← IO.mkRef false
  let registry ← IO.ofExcept <| Registry.empty.registerServerStreaming echoMethod fun _ => do
    return { messages := {
      recv? := do
        started.set true
        GrpcM.awaitPromise release
        return none
      cancel := do
        cancellations.modify (· + 1)
        throw (Status.internal "failed cleanup") } }
  let emit (frames : Array _root_.Http2.Frame) : IO Unit := do
    if streamEnded 1 frames then
      failed.set true
      throw (IO.userError "failed deadline admission")
  try
    let headers ← headersFor 1 (requestHeaders.insert "grpc-timeout" "500m")
    let data ← frameWire .data _root_.Http2.FrameFlag.endStream 1 (grpcMessageBytes .empty)
    processShared registry state emit (headers ++ data)
    expect (← awaitFlag started 5000) "receive never started"
    expect (← awaitFlag failed 5000) "deadline did not attempt admission"
    awaitConnection state (fun s => s.closing && s.retiringCalls.size == 1 && s.pendingWrites == 0)
      "failed writer lost the retirement record"
    let some owner := (← state.atomically get).retiringCalls[0]?
      | throw (IO.userError "missing retiring owner")
    let joining ← Std.Async.Async.toIO (Grpc.Http2.Connection.cancelActiveSharedOwned state)
    expect (!(← IO.hasFinished joining) && !(← IO.hasFinished owner.dispatch.task))
      "cleanup returned while the exact receive was suspended"
    release.resolve ()
    expect (← awaitTaskFinished joining 5000) "failed cleanup stranded the retirement join"
    let final ← joining.block
    expect (final.callOwnerCount == 0 && (← IO.hasFinished owner.dispatch.task) &&
        (← IO.hasFinished owner.task)) "failed cleanup left an unjoined task"
    expectEq (← cancellations.get) 1 "cleanup failure caused a duplicate cancel"
  finally
    release.resolve ()
    discard <| (Grpc.Http2.Connection.cancelActiveSharedOwned state).block

/-- Block the transport after a successful terminal commit. Two other
deadlines must both fence their calls while writer admission is blocked.
The earlier success must remain the only terminal for its stream. -/
private def testExpiryBehindWriter : IO Unit := do
  let (state, output) ← sharedConnection
  let parked ← IO.Promise.new
  let release ← IO.Promise.new
  let first ← IO.mkRef (none : Option CancellationSignal)
  let cancellations ← IO.mkRef 0
  let registry ← IO.ofExcept <| Registry.empty.registerUnary echoMethod fun request => do
    if request.data == "first".toUTF8 then
      first.set (some request.cancellation)
    else
      let reason ← request.toRequestContext.waitCancelled
      if reason == .deadline then cancellations.modify (· + 1)
      throw reason.toStatus
    return { data := request.data, status := Status.ok }
  let emit (frames : Array _root_.Http2.Frame) : IO Unit := do
    if streamEnded 1 frames then
      parked.resolve ()
      discard <| IO.wait release.result?
    output.modify (· ++ frames)
  let process := processShared registry state emit
  let wire (id : Nat) (timeout : String) (text : String) : IO ByteArray := do
    let headers ← headersFor id (requestHeaders.insert "grpc-timeout" timeout)
    return headers ++ (← frameWire .data _root_.Http2.FrameFlag.endStream id
      (grpcMessageBytes text.toUTF8))
  try
    process (← wire 1 "200m" "first")
    expect (← awaitTaskFinished parked.result? 5000) "terminal commit did not reach the writer"
    let some scheduler := (← state.atomically get).deadlineScheduler
      | throw (IO.userError "no timed scheduler")
    expectEq (← scheduler.registrationCount) 0 "terminal commit retained its timer"
    -- HEADERS alone do not require the writer to return connection DATA credit.
    let headers ← headersFor 3 (requestHeaders.insert "grpc-timeout" "300m")
    let later ← headersFor 5 (requestHeaders.insert "grpc-timeout" "450m")
    process (headers ++ later)
    awaitConnection state (fun s => s.retiringCalls.size == 2 && s.pendingWrites == 3)
      "one deadline blocked scheduler delivery to a later call"
    let some observed ← first.get | throw (IO.userError "first handler not captured")
    expect (!(← observed.isCancelled)) "deadline overwrote a committed terminal"
    expectEq (← scheduler.registrationCount) 0 "scheduler retained expired calls"
    expect ((← output.get).all (·.header.frameType == .windowUpdate))
      "a response overtook the first writer position"
  finally
    release.resolve ()
  expect (← awaitNoActiveDispatches state 5000) "writer release stranded a retiring call"
  let blocks ← decodeServerHeaderBlocks (← output.get)
  expectEq (blocks.filterMap fun b => b.headers.get? "grpc-status") #["0", "4", "4"]
    "deadline output was duplicated, lost or reordered"
  expectEq (← cancellations.get) 0 "incomplete requests entered application handlers"
  discard <| (Grpc.Http2.Connection.cancelActiveSharedOwned state).block

/-- Feed a complete message and part of the next prefix before effectful
authorization returns. The initial bytes and live feed must stay in order. -/
private def testStagedStreamingInput : IO Unit := do
  let (state, output) ← sharedConnection
  let entered ← IO.mkRef false
  let allow ← IO.Promise.new
  let first ← IO.mkRef false
  let base ← IO.ofExcept <| Registry.empty.registerClientStreaming echoMethod fun request => do
    let some head ← request.messages.recv? | throw (Status.internal "missing staged head")
    first.set true
    let tail ← request.messages.collectUpTo 2
    return { data := tail.foldl ByteArray.append head, status := Status.ok }
  let registry := base.withRequestHeaderAuthorizer fun entry ctx => do
    entered.set true
    ctx.awaitPromise allow
    return .accept entry.handler
  let process := processShared registry state (fun frames => output.modify (· ++ frames))
  let second := grpcMessageBytes "second".toUTF8
  let prefixBytes := grpcMessageBytes "first".toUTF8 ++ second.extract 0 3
  let rest := second.extract 3 second.size ++ grpcMessageBytes "third".toUTF8
  try
    process ((← headersFor 1) ++ (← frameWire .data 0 1 prefixBytes))
    expect (← awaitFlag entered 1000) "authorizer did not start at END_HEADERS"
    let pending ← state.atomically get
    expect (pending.activeRequestStreams.isEmpty && !(← first.get) &&
        pending.streams[0]?.any (fun s => s.authorization.isNone && s.body == prefixBytes))
      "pre-authorization DATA reached a handler or was discarded"
    expect (!(← output.get).any (fun f => f.header.streamId == 1))
      "pre-authorization DATA was credited early"
    allow.resolve ()
    expect (← awaitFlag first 1000) "staged message was not available before END_STREAM"
    process (← frameWire .data _root_.Http2.FrameFlag.endStream 1 rest)
    expect (← awaitNoActiveDispatches state 5000) "staged stream did not retire"
    let frames ← output.get
    expectEq (responseBodyForStream frames 1) (grpcMessageBytes "firstsecondthird".toUTF8)
      "staged and live streaming fragments were reordered"
    expectEq (grpcStatusForStream? (← decodeServerHeaderBlocks frames) 1) (some "0")
      "staged request failed"
  finally
    allow.resolve ()
    discard <| (Grpc.Http2.Connection.cancelActiveSharedOwned state).block

/-- A rejected staged prefix must never reach the gRPC decompressor or handler. -/
private def testRejectedStagedInput : IO Unit := do
  let (state, output) ← sharedConnection
  let deny ← IO.Promise.new
  let invoked ← IO.mkRef false
  let base ← IO.ofExcept <| Registry.empty.registerUnary echoMethod fun _ => do
    invoked.set true
    return { data := .empty, status := Status.ok }
  let registry := base.withRequestHeaderAuthorizer fun _ ctx => do
    ctx.awaitPromise deny
    return .reject (Status.error .unauthenticated "denied")
  let process := processShared registry state (fun frames => output.modify (· ++ frames))
  try
    let invalid := ByteArray.mk #[0xff, 0xff, 0xff, 0xff, 0xff]
    process ((← headersFor 1) ++ (← frameWire .data _root_.Http2.FrameFlag.endStream 1 invalid))
    expect ((← state.atomically get).streams[0]?.any (·.body == invalid))
      "malformed DATA was processed before authorization"
    deny.resolve ()
    expect (← awaitNoActiveDispatches state 5000) "denied request was retained"
    expect (!(← invoked.get)) "denied request invoked the handler"
    let blocks ← decodeServerHeaderBlocks (← output.get)
    expectEq (grpcStatusForStream? blocks 1) (some "16") "DATA error overtook the policy"
  finally
    deny.resolve ()
    discard <| (Grpc.Http2.Connection.cancelActiveSharedOwned state).block

def main : IO Unit := do
  testStagedStreamingInput
  testRejectedStagedInput
  IO.println "authorization preserves staged streaming fragments and fences rejected DATA"
  for credit in [0, 1, 6, 11] do testExpiryAtStreamWindow credit
  testExpiryBehindWriter
  testFailedDeadlineRetirement
  IO.println "deadline serialization respects DATA boundaries and writer admission"
  testWindowUpdateDuringResponseAdmission
  IO.println "WINDOW_UPDATE respects response admission order"
  testResetAfterCommittedData false
  testResetAfterCommittedData true
  IO.println "application abort and automatic resets follow committed DATA"
  testResetBeforeDataAdmission
  IO.println "peer reset discards late DATA and permits graceful drain"
  testResetInRejectionChunk
  IO.println "peer reset discards queued DATA during another stream's rejection"
  testPendingBodyDeadlineRemoval
  IO.println "pending deadlines removed on completion, trailers and resets"
  testLazyAuthorizationScheduler
  IO.println "timed authorization lazily installs the connection scheduler"
  testRequestStreamCancellationIsolation
  IO.println "input cancellation preserves multiplexed streams"
  testStreamingRequestTrailers
  IO.println "request trailers detect truncated streaming messages"
  testPlaintextWriterOverflow
  IO.println "h2c writer overflow cancels authorization and records a transport failure"
  testHandlerCrashReturnsStatus
  IO.println "handler crash returns status ok"
  testAggregateRequestLimitBeforeEndStream
  IO.println "aggregate request limit rejects DATA before END_STREAM"
  testAggregateDecodedRetentionBound
  IO.println "aggregate decoded retention bound rejects gzip expansion"
  testStreamingDecodedRetentionBound
  IO.println "streaming decoded retention bound rejects gzip expansion"
  testResponseHpackWithoutDynamicEntries
  testResponseHpackCommitOrder
  IO.println "response HPACK updates reach the peer in commit order"
  testPendingBodyDeadlineIndependentOfBlockedAuthorization
  IO.println "pending-body deadline is independent of blocked cross-stream authorization"
  testPeerRstCancelsDispatchWithoutEchoReset
  IO.println "peer RST cancels dispatch without an echo reset"
  testPeerRstCancelsDeadlineHandlerWithoutEchoReset
  IO.println "peer RST cancels a timed handler without an echo reset"
  testManagedH2CDeadlineThenConnectionReuse
  IO.println "managed h2c handler deadline preserves connection reuse"
  testManagedH2CAuthorizerDeadlineThenConnectionReuse
  IO.println "managed h2c authorizer deadline preserves connection reuse"
  IO.println "all hardening assertions passed"
