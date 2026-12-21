module

import Std.Async.TCP
import all Http2.WriterBudget

import Std.Async.Timer
import Grpc
import all Grpc.Client
import all Grpc.Http2.Server
import Grpc.Tls.ServerConfig

open Grpc

/-! Connection lifecycle: a connection that dies must say why.

Every teardown path records a `CloseCause`; once HTTP/2 is established and the
peer remains readable, it can read that cause as GOAWAY debug data before the
bounded retirement attempt. The server always keeps the local record in
`Grpc.Server.closedConnections`, including peer EOF and pre-HTTP/2 TLS failure.
-/

def expect (condition : Bool) (message : String) : IO Unit := do
  unless condition do throw (IO.userError message)

def expectEq [BEq α] (actual expected : α) (message : String) : IO Unit := do
  expect (actual == expected) message

def expectStatusOk [Repr ε] (result : Except ε α) : IO α := do
  match result with
  | .ok value => pure value
  | .error error => throw (IO.userError (repr error).pretty)

/-- Generous: only bounds how long a genuine failure takes to report. -/
def observeTimeoutMs : Nat := 5000

partial def waitUntil (message : String) (remainingMs : Nat) (check : IO Bool) : IO Unit := do
  if ← check then
    pure ()
  else if remainingMs == 0 then
    throw (IO.userError message)
  else
    IO.sleep 1
    waitUntil message (remainingMs - 1) check

partial def awaitTaskWithin (task : Task (Except IO.Error α)) (remainingMs : Nat) :
    IO (Option α) := do
  if ← IO.hasFinished task then
    match task.get with
    | .ok value => pure (some value)
    | .error err => throw err
  else if remainingMs == 0 then
    pure none
  else
    IO.sleep 1
    awaitTaskWithin task (remainingMs - 1)

structure ReadHttp2FrameState where
  decoder : _root_.Http2.Frame.DecodeState := {}
  frames : Array _root_.Http2.Frame := #[]

partial def readFramesUntilFromSocket (client : Std.Async.TCP.Socket.Client)
    (state : ReadHttp2FrameState) (done : Array _root_.Http2.Frame -> Bool) :
    IO ReadHttp2FrameState := do
  if done state.frames then
    pure state
  else
    match ← (client.recv? 8192).block with
    | none => pure state
    | some chunk =>
        let decoded ← expectStatusOk (_root_.Http2.Frame.decodeChunk state.decoder chunk)
        readFramesUntilFromSocket client
          { decoder := { buffered := decoded.buffered },
            frames := state.frames.append decoded.frames }
          done

def readFramesUntil (client : Std.Async.TCP.Socket.Client) (state : ReadHttp2FrameState)
    (done : Array _root_.Http2.Frame -> Bool) (message : String) : IO ReadHttp2FrameState := do
  let readTask ← IO.asTask (readFramesUntilFromSocket client state done)
  match ← awaitTaskWithin readTask observeTimeoutMs with
  | some result =>
      unless done result.frames do
        throw (IO.userError (message ++ " (peer closed first)"))
      pure result
  | none =>
      IO.cancel readTask
      throw (IO.userError message)

partial def drainToEof (client : Std.Async.TCP.Socket.Client) : IO Unit := do
  match ← (client.recv? 8192).block with
  | none => pure ()
  | some _ => drainToEof client

/-- The peer's write side must actually end, not merely go quiet. -/
def expectPeerClosed (client : Std.Async.TCP.Socket.Client) (message : String) : IO Unit := do
  let eofTask ← IO.asTask (drainToEof client)
  match ← awaitTaskWithin eofTask observeTimeoutMs with
  | some _ => pure ()
  | none =>
      IO.cancel eofTask
      throw (IO.userError message)

def hasGoAway (frames : Array _root_.Http2.Frame) : Bool :=
  frames.any fun frame => frame.header.frameType == _root_.Http2.FrameType.goAway

def firstGoAway (frames : Array _root_.Http2.Frame) : IO _root_.Http2.GoAway.Decoded := do
  match frames.find? (fun frame => frame.header.frameType == _root_.Http2.FrameType.goAway) with
  | none => throw (IO.userError "expected a GOAWAY frame")
  | some frame => expectStatusOk (_root_.Http2.GoAway.decode frame)

def goAwayReason (decoded : _root_.Http2.GoAway.Decoded) : String :=
  String.fromUTF8! decoded.debugData

def clientSettingsWire (ack : Bool) : IO ByteArray := do
  let frame ← expectStatusOk (_root_.Http2.Settings.frame #[] (ack := ack))
  expectStatusOk (_root_.Http2.Frame.encode frame)

def connectRaw (server : Grpc.Server.Instance) : IO Std.Async.TCP.Socket.Client := do
  let client ← Std.Async.TCP.Socket.Client.mk
  (client.connect server.localAddress).block
  client.noDelay
  pure client

def closeCauses (server : Grpc.Server.Instance) : IO (Array Grpc.Http2.Server.CloseCause) := do
  pure ((← Grpc.Server.closedConnections server).map (·.cause))

def activeConnectionCount (server : Grpc.Server.Instance) : IO Nat := do
  match server.activeConnections with
  | none => pure 0
  | some connections => connections.atomically do pure (← get).size

def ownedConnectionCount (server : Grpc.Server.Instance) : IO Nat := do
  match server.connectionTasks with
  | none => pure 0
  | some owners => owners.atomically do pure (← get).size

def isKeepaliveTimeout : Grpc.Http2.Server.CloseCause → Bool
  | .keepaliveTimeout => true
  | _ => false

def isProtocolError : Grpc.Http2.Server.CloseCause → Bool
  | .protocolError _ => true
  | _ => false

/-- A connection killed for a known reason emits a GOAWAY naming that reason
before the socket is retired, and the client can attribute the close it then
observes.  The reason here is a keepalive PING the raw peer never acknowledges. -/
def testKeepaliveTimeoutIsAttributable : IO Unit := do
  let server ← Grpc.Server.serve Registry.empty {
    address := Grpc.Server.loopback 0,
    keepaliveIntervalMs := some 25,
    keepaliveTimeoutMs := 50
  }
  let client ← connectRaw server
  -- A complete client preface, then silence: PINGs are never acknowledged.
  (client.send (_root_.Http2.connectionPreface.append (← clientSettingsWire false))).block

  let state ← readFramesUntil client {} hasGoAway
    "keepalive timeout did not emit a GOAWAY"
  let goAway ← firstGoAway state.frames
  expectEq (goAwayReason goAway) "keepalive ping timeout"
    "keepalive-timeout GOAWAY must name the keepalive timeout as the cause"
  expectEq goAway.errorCode _root_.Http2.ErrorCode.noError
    "a keepalive timeout is not a framing violation by the peer"
  expectPeerClosed client "keepalive timeout did not retire the socket"

  waitUntil "keepalive timeout was not recorded on the server" observeTimeoutMs do
    pure ((← closeCauses server).any isKeepaliveTimeout)
  Grpc.Server.shutdown server
  Grpc.Server.wait server

/-- A connection error kills the connection, and the GOAWAY carries the status
message so the peer knows which of its bytes were fatal.  Here the client
preface is followed by a SETTINGS *ack*, which RFC 9113 §3.4 forbids. -/
def testConnectionErrorIsAttributable : IO Unit := do
  let server ← Grpc.Server.serve Registry.empty { address := Grpc.Server.loopback 0 }
  let client ← connectRaw server
  (client.send (_root_.Http2.connectionPreface.append (← clientSettingsWire true))).block

  let state ← readFramesUntil client {} hasGoAway
    "connection error did not emit a GOAWAY"
  let goAway ← firstGoAway state.frames
  expectEq goAway.errorCode _root_.Http2.ErrorCode.protocolError
    "the invalid initial SETTINGS acknowledgement must produce PROTOCOL_ERROR"
  expect (((goAwayReason goAway).splitOn "SETTINGS").length > 1)
    ("connection-error GOAWAY must carry the failing status, got: " ++ goAwayReason goAway)
  expectPeerClosed client "connection error did not retire the socket"

  waitUntil "connection error was not recorded on the server" observeTimeoutMs do
    pure ((← closeCauses server).any isProtocolError)
  let recorded ← Grpc.Server.closedConnections server
  match recorded.find? (fun closed => isProtocolError closed.cause) with
  | none => throw (IO.userError "expected a recorded protocol-error close")
  | some closed =>
      expectEq closed.cause.describe (goAwayReason goAway)
        "the recorded cause and the cause the peer was told must agree"
  Grpc.Server.shutdown server
  Grpc.Server.wait server

/-- An ordinary peer half-close is attributed too and does not provoke a GOAWAY,
but the server must still finish its own write side so the peer observes EOF. -/
def testPeerCloseIsAttributable : IO Unit := do
  let server ← Grpc.Server.serve Registry.empty { address := Grpc.Server.loopback 0 }
  let client ← connectRaw server
  (client.send (_root_.Http2.connectionPreface.append (← clientSettingsWire false))).block
  let _ ← readFramesUntil client {} (fun frames => frames.size > 0)
    "server did not send its preface"
  (client.shutdown).block

  waitUntil "peer close was not recorded on the server" observeTimeoutMs do
    pure (!(← Grpc.Server.closedConnections server).isEmpty)
  let causes ← closeCauses server
  expect (causes.any fun cause => match cause with | .peerClosed => true | _ => false)
    "a peer-initiated close must be recorded as such"
  expectPeerClosed client "server did not answer peer half-close with a local FIN"
  Grpc.Server.shutdown server
  Grpc.Server.wait server

/-- The accept loop is observable while the server runs, so a dead one is a
reportable failure rather than clients hanging on connect. -/
def testAcceptLoopIsObservable : IO Unit := do
  let server ← Grpc.Server.serve Registry.empty { address := Grpc.Server.loopback 0 }
  expect (← Grpc.Server.checkAccepting server) "a fresh server must report that it accepts"
  match ← Grpc.Server.acceptFailure? server with
  | none => pure ()
  | some err => throw (IO.userError s!"live accept loop reported a failure: {err}")

  let client ← connectRaw server
  (client.send (_root_.Http2.connectionPreface.append (← clientSettingsWire false))).block
  let _ ← readFramesUntil client {} (fun frames => frames.size > 0)
    "accepting server did not serve the accepted connection"
  (client.shutdown).block

  Grpc.Server.shutdown server
  Grpc.Server.wait server
  expect (!(← Grpc.Server.checkAccepting server)) "a shut-down server must not report accepting"
  match ← Grpc.Server.acceptFailure? server with
  | none => pure ()
  | some err => throw (IO.userError s!"clean shutdown reported an accept failure: {err}")

/-- A plaintext send can fail while the peer deliberately keeps its write side
open, so socket receive alone cannot wake the client reader.  The writer's
sticky failure selector must wake that exact reader, which owns state failure
and bounded transport retirement; both background handles then terminate before
an explicit `Client.close`. -/
def testPlaintextClientWriterFailureWakesReader : IO Unit := do
  let listener ← Std.Async.TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 8
  let address ← listener.getSockName
  let acceptTask ← Std.Async.Async.toIO listener.accept
  let connection ← Client.connect { address := address }
  let peer ← Std.Async.Async.block (Std.Async.Async.ofAsyncTask acceptTask)

  -- Ensure the initial preface has left the sole writer before making future
  -- sends fail. `shutdown` is local write-side only: `peer` remains open for
  -- writing, so the client's reader cannot observe EOF and must use the token.
  let some preface ← (peer.recv? 4096).block
    | throw (IO.userError "raw peer closed before receiving the client preface")
  expect (!preface.isEmpty) "client emitted an empty HTTP/2 preface"
  (connection.socket.shutdown).block

  match ← Std.Async.Async.block
      (Client.start connection "/lean.example.proto.NoteService/Echo") with
  | .error status =>
      throw (IO.userError s!"call was rejected before exercising writer failure: {status.messageD}")
  | .ok _ => pure ()

  waitUntil "plaintext writer failure did not wake and retire the reader" observeTimeoutMs do
    Client.backgroundTasksFinished connection
  let dead ← connection.state.atomically do pure (← get).dead
  match dead with
  | none => throw (IO.userError "finished reader did not mark the failed writer connection dead")
  | some status =>
      let some first ← connection.writerFailure.get
        | throw (IO.userError "failed socket writer did not publish its cause")
      expectEq status.messageD (toString first) "reader lost the original socket error"
      -- A later admission now fails against a closed budget. Its generic
      -- queue error must not replace the socket error.
      let .error _ ← Client.TestSupport.enqueueAcknowledged connection ⟨#[1]⟩
        | throw (IO.userError "closed writer accepted a write")
      expectEq ((← connection.writerFailure.get).map toString) (some (toString first))
        "second writer failure replaced the first one"
  match ← Std.Async.Async.block
      (Client.start connection "/lean.example.proto.NoteService/Echo") with
  | .ok _ => throw (IO.userError "writer-failed connection accepted a new call")
  | .error _ => pure ()

  Std.Async.Async.block (Client.close connection)
  try (peer.shutdown).block catch _ => pure ()

/-- Deliberately supply a rendezvous channel without a reader. A budget
reservation cannot turn a failed channel admission into a blocking send. -/
private def testUnavailableWriter : IO Unit := do
  let failures ← IO.mkRef 0
  let writer : Grpc.Http2.Server.SocketWriter := {
    outbound := ← Std.CloseableChannel.new (some 0)
    task := Task.pure (.ok ())
    budget := ← _root_.Http2.WriterBudget.create {}
    stopToken := ← Std.CancellationToken.new
    onError := fun _ => failures.modify (· + 1) }
  let send ← IO.asTask <| Grpc.Http2.Server.sendBytes writer ⟨#[1, 2, 3]⟩
  try
    expect (← (Grpc.Internal.waitTaskWithin send observeTimeoutMs).block)
      "server writer waited for channel capacity"
    expect (!send.get.isOk && (← failures.get) == 1)
      "failed admission did not report one transport failure"
    let stats ← writer.budget.snapshot
    expect (stats.items == 0 && stats.bytes == 0 && stats.peakItems == 1)
      "failed channel admission leaked a writer reservation"
  finally discard <| writer.outbound.close.toBaseIO

/-- Leave a writer position unresolved across the GOAWAY transition.
The drain callback can re-enter the connection and must run exactly once,
after emission and after releasing the last reservation. -/
private def testWriterDrainWake : IO Unit := do
  let previous : IO.Promise (Except Status Unit) ← IO.Promise.new
  let initial := Grpc.Http2.Connection.initialState
  let state ← Std.Mutex.new { initial with writerTail := previous.result? }
  let (protocol, frame) ← expectStatusOk (_root_.Http2.Connection.beginGoAway initial.protocol)
  let order ← IO.mkRef (#[] : Array String)
  let wake : BaseIO Unit := do
    let snapshot ← state.atomically get
    if snapshot.onDrain.isNone && Grpc.Http2.Connection.isDrainedAfterOutboundGoAway snapshot then
      order.modify (·.push "drained")
  let emitted (_ : Array _root_.Http2.Frame) : IO Unit := order.modify (·.push "emitted")
  let start ← IO.asTask <| Std.Async.Async.toIO <|
    Grpc.Http2.Connection.commitFramesAsync state emitted do
      modify fun s => { s with protocol, onDrain := some wake }
      return .ok #[frame]
  try
    let some pending ← awaitTaskWithin start observeTimeoutMs
      | throw (IO.userError "writer admission blocked its caller")
    expect (!(← IO.hasFinished pending)) "writer ignored the previous FIFO position"
    expectEq (← state.atomically get).pendingWrites 1 "GOAWAY failed to reserve admission"
    expect (← order.get).isEmpty "reader stopped before the last writer reached the FIFO"
    previous.resolve (.ok ())
    let some result ← awaitTaskWithin pending observeTimeoutMs
      | throw (IO.userError "writer drain wake re-entered a locked connection")
    discard <| expectStatusOk result
    discard <| expectStatusOk (← (Grpc.Http2.Connection.commitFramesAsync state emitted
      (pure (.ok #[]))).block)
    expectEq (← order.get) #["emitted", "drained"] "writer drain notification order"
  finally previous.resolve (.ok ())

/-- A silent peer sends nothing after GOAWAY. Only release of the final
application or retirement owner can wake the reader. No server wait, peer
close or extra WINDOW_UPDATE is allowed to drive the shutdown. -/
private def testSilentPeerDrain (reset : Bool) : IO Unit := do
  let method : MethodName := { service := "grpc.test.Drain", method := "Echo" }
  let started ← IO.mkRef false
  let release ← IO.Promise.new
  let registry ← IO.ofExcept <| Registry.empty.registerUnary method fun _ => do
    started.set true
    GrpcM.awaitPromise release
    return { data := "done".toUTF8 }
  let server ← Grpc.Server.serve registry { address := Grpc.Server.loopback 0 }
  let peer ← connectRaw server
  try
    let metadata := _root_.Http2.Headers.empty
      |>.insert ":method" "POST" |>.insert ":scheme" "http"
      |>.insert ":authority" "localhost" |>.insert ":path" method.path
      |>.insert "content-type" "application/grpc" |>.insert "te" "trailers"
    let (headers, _) ← expectStatusOk <| _root_.Http2.Hpack.encodeHeaderBlock {} metadata
    let data ← expectStatusOk <| Message.encode { data := .empty }
    let frame := fun (frameType : _root_.Http2.FrameType) (flags : UInt8) (payload : ByteArray) =>
      ({ header := { length := payload.size, streamId := 1, frameType, flags }, payload } :
        _root_.Http2.Frame)
    let wire ← expectStatusOk <| _root_.Http2.Frame.encodeBatch #[
      frame .headers _root_.Http2.FrameFlag.endHeaders headers,
      frame .data _root_.Http2.FrameFlag.endStream data]
    (peer.send (_root_.Http2.connectionPreface ++ (← clientSettingsWire false) ++ wire)).block
    waitUntil "silent peer handler did not start" observeTimeoutMs started.get
    let [active] := (← Grpc.Http2.Server.activeConnectionSnapshot server).toList
      | throw (IO.userError "missing drain connection")
    if reset then
      let rst ← expectStatusOk <| _root_.Http2.RstStream.frame 1 .cancel
      (peer.send (← expectStatusOk (_root_.Http2.Frame.encode rst))).block
      waitUntil "reset did not transfer ownership" observeTimeoutMs do
        return (← active.stateMutex.atomically get).retiringCalls.size == 1
    (Grpc.Server.shutdownAsync server).block
    let first ← readFramesUntil peer {} hasGoAway "no graceful GOAWAY"
    let [owner] := (← Grpc.Http2.Server.connectionTaskSnapshot server).toList
      | throw (IO.userError "missing drain owner")
    expect (!(← active.stopToken.isCancelled)) "GOAWAY skipped outstanding owner"
    release.resolve ()
    let deadline ← Grpc.Internal.deadlineAfterMs (some observeTimeoutMs)
    expect (← (owner.waitUntil deadline).block) "silent peer kept drained reader asleep"
    unless reset do
      let response ← readFramesUntil peer first (fun frames => frames.any fun f =>
        f.header.streamId == 1 && f.header.frameType == .headers &&
          _root_.Http2.FrameFlag.has f.header.flags _root_.Http2.FrameFlag.endStream)
        "reader stopped before admitting the final trailers"
      let expected ← expectStatusOk <| Message.encode { data := "done".toUTF8 }
      expect (response.frames.any fun f => f.header.frameType == .data && f.payload == expected)
        "final response was lost while draining"
    expectPeerClosed peer "reader did not retire the silent peer"
    expect ((← closeCauses server).any fun cause => match cause with
      | .serverShutdown => true | _ => false) "incorrect graceful close cause"
  finally
    release.resolve ()
    try peer.shutdown.block catch _ => pure ()
    (Grpc.Server.shutdownAsync server).block
    (Grpc.Server.waitAsync server (some 0)).block

def cooperativeResponseWait (ctx : RequestContext) (started : IO.Ref Bool) : GrpcM (Option ByteArray) := do
  started.set true
  throw (← ctx.waitCancelled).toStatus

partial def uncooperativeResponseWait (started release : IO.Ref Bool) :
    GrpcM (Option ByteArray) := do
  started.set true
  if ← release.get then
    throw (Status.cancelled "test released uncooperative response handler")
  GrpcM.ofAsync (Std.Async.sleep 10)
  uncooperativeResponseWait started release

partial def neverReturningStreamCancel (release : IO.Ref Bool) : GrpcM Unit := do
  if ← release.get then
    pure ()
  else
    GrpcM.ofAsync (Std.Async.sleep 10)
    neverReturningStreamCancel release

def startStreamingRequest (server : Grpc.Server.Instance) (path : String) :
    IO Client.Connection := do
  let connection ← Client.connect { address := server.localAddress }
  let call ← match ← Std.Async.Async.block (Client.start connection path) with
    | .ok call => pure call
    | .error status => throw (IO.userError status.messageD)
  discard <| expectStatusOk (← Std.Async.Async.block (call.send ByteArray.empty))
  discard <| expectStatusOk (← Std.Async.Async.block call.closeSend)
  pure connection

/-- The ordinary nested-cancellation path invokes a response-stream callback
exactly once, joins its cooperative handler, and retires both public owner
registries before a finite post-shutdown wait returns. -/
def testShutdownOwnsCooperativeStreamCancellation : IO Unit := do
  let method : MethodName := {
    service := "lean.example.proto.LifecycleService",
    method := "CooperativeStream"
  }
  let recvStarted ← IO.mkRef false
  let cancelCount ← IO.mkRef 0
  let registry ← IO.ofExcept <| Registry.empty.registerServerStreaming method fun request => do
    pure {
      messages := {
        recv? := cooperativeResponseWait request.toRequestContext recvStarted,
        cancel := cancelCount.modify fun count => count + 1
      },
      status := Status.ok
    }
  let server ← Grpc.Server.serve registry { address := Grpc.Server.loopback 0 }
  let connection ← startStreamingRequest server method.path
  waitUntil "cooperative response stream did not enter recv" observeTimeoutMs recvStarted.get

  Grpc.Server.shutdown server
  let waitTask ← IO.asTask (Grpc.Server.wait server (drainTimeoutMs := some 0))
  match ← awaitTaskWithin waitTask observeTimeoutMs with
  | none =>
      IO.cancel waitTask
      throw (IO.userError "finite shutdown did not join cooperative stream cancellation")
  | some () => pure ()
  expectEq (← cancelCount.get) 1
    "cooperative response cancel callback must be taken exactly once"
  expectEq (← activeConnectionCount server) 0
    "cooperative stream shutdown left an active connection"
  expectEq (← ownedConnectionCount server) 0
    "cooperative stream shutdown left a retained connection owner"
  Std.Async.Async.block (Client.close connection)

/-- Arbitrary user cancellation must never execute inline in `Server.wait` or
be orphaned. Both the never-returning response cancel and its uncooperative
handler remain beneath the exact managed connection task; finite wait reports
the ownership timeout and leaves that task and connection observable. -/
def testFiniteWaitRetainsUncooperativeNestedCancellation : IO Unit := do
  let method : MethodName := {
    service := "lean.example.proto.LifecycleService",
    method := "UncooperativeStream"
  }
  let recvStarted ← IO.mkRef false
  let cancelStarted ← IO.mkRef false
  let cancelCount ← IO.mkRef 0
  let release ← IO.mkRef false
  let registry ← IO.ofExcept <| Registry.empty.registerServerStreaming method fun _ => do
    pure {
      messages := {
        recv? := uncooperativeResponseWait recvStarted release,
        cancel := do
          cancelCount.modify fun count => count + 1
          cancelStarted.set true
          neverReturningStreamCancel release
      },
      status := Status.ok
    }
  let server ← Grpc.Server.serve registry { address := Grpc.Server.loopback 0 }
  let connection ← startStreamingRequest server method.path
  waitUntil "uncooperative response stream did not enter recv" observeTimeoutMs recvStarted.get

  Grpc.Server.shutdown server
  let waitTask ← IO.asTask do
    try
      Grpc.Server.wait server (drainTimeoutMs := some 0)
      pure (none : Option IO.Error)
    catch err =>
      pure (some err)
  let waitError ← match ← awaitTaskWithin waitTask observeTimeoutMs with
    | none =>
        IO.cancel waitTask
        throw (IO.userError "finite Server.wait synchronously hung in user stream cancellation")
    | some none =>
        throw (IO.userError "finite Server.wait silently retired uncooperative nested work")
    | some (some err) => pure err
  expect (((toString waitError).splitOn "connection owner did not retire").length > 1)
    s!"finite wait reported the wrong ownership failure: {waitError}"
  waitUntil "never-returning response cancel callback did not start" observeTimeoutMs
    cancelStarted.get
  expectEq (← cancelCount.get) 1
    "shutdown races must take a never-returning response cancel callback once"
  expectEq (← activeConnectionCount server) 1
    "uncooperative nested work lost its observable active connection"
  expectEq (← ownedConnectionCount server) 1
    "uncooperative nested work lost its exact registered connection owner"
  -- Release the simulated permanently-blocked user code. The same retained
  -- owner must resume, perform its one cleanup path, and disappear; no detached
  -- rescue task is allowed to do this for it.
  release.set true
  let cleanupTask ← IO.asTask (Grpc.Server.wait server (drainTimeoutMs := some 0))
  match ← awaitTaskWithin cleanupTask observeTimeoutMs with
  | none =>
      IO.cancel cleanupTask
      throw (IO.userError "retained connection owner did not resume after releasing user code")
  | some () => pure ()
  expectEq (← activeConnectionCount server) 0
    "released nested work left an active connection"
  expectEq (← ownedConnectionCount server) 0
    "released nested work left a registered connection owner"
  Std.Async.Async.block (Client.close connection)

/-! ## The same guarantees over TLS

A TLS connection used to die in silence: its error was swallowed, it registered
no `ActiveConnection`, so it took part in neither graceful shutdown nor the
`closedConnections` record, and nothing it sent on the way out was attributable.
These are the h2c tests above, re-run through a real TLS 1.3 session — which also
pins that the teardown bytes are *sealed*: a GOAWAY written straight to the
socket would be plaintext on an encrypted stream, and `feedInbound` below could
not decrypt it. -/

def tlsIdentity : IO Grpc.Http2.Server.TlsConfig := do
  let certificateDer ← IO.FS.readBinFile "Test/Fixtures/Tls/server_cert.der"
  let signingKey ← IO.FS.readBinFile "Test/Fixtures/Tls/server_key.raw"
  pure { certificateChain := #[certificateDer], signingKey := signingKey }

/-- A TLS handshake can succeed before the outer writer rejects the
HTTP/2 preface. Initialization must cooperatively retire the adopted
session, preserve the admission error and wake the server's TLS reader. -/
private def testTlsOpeningRollback : IO Unit := do
  let server ← Grpc.Server.serveTls Registry.empty (← tlsIdentity)
    { address := Grpc.Server.loopback 0 }
  try
    let opening ← Std.Async.Async.toIO <| Client.connectTlsAsync {
      address := server.localAddress, writerLimits := { maxBytes := 1 } } {
      serverName := some "localhost"
      trustAnchorsPEM := some (← IO.FS.readFile "Test/Fixtures/Tls/server_cert.pem") }
    expect (← (Grpc.Internal.waitTaskWithin opening observeTimeoutMs).block)
      "TLS opening rollback did not finish"
    let .error err := opening.get | throw (IO.userError "TLS preface exceeded outer budget")
    expect ((toString err).contains "gRPC writer queue capacity exceeded")
      s!"TLS opening lost the initial writer failure: {err}"
    waitUntil "TLS opening rollback left the peer waiting" observeTimeoutMs do
      return !(← closeCauses server).isEmpty && (← activeConnectionCount server) == 0
  finally
    (Grpc.Server.shutdownAsync server).block
    (Grpc.Server.waitAsync server (some 0)).block

/-- Legacy credentials must fail validation before the listener is published. -/
private def testTlsInvalidLegacyIdentity : IO Unit := do
  let identity ← tlsIdentity
  let seed := identity.signingKey
  let wrongSeed := seed.set! 0 (seed[0]! ^^^ 1)
  -- Occupy the address so a premature bind would report a socket error.
  let listener ← Std.Async.TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 1
  let address ← listener.getSockName
  for (invalid, expected) in [
      ({ identity with signingKey := seed.extract 0 31 }, "32-byte Ed25519 seed"),
      ({ identity with signingKey := seed.push 0 }, "32-byte Ed25519 seed"),
      ({ identity with certificateChain := identity.certificateChain.push .empty }, "32-byte Ed25519 seed"),
      ({ identity with signingKey := wrongSeed }, "identity key does not match"),
      ({ identity with certificateChain := #[⟨#[0x30, 0]⟩] }, "invalid TLS server identity"),
      ({ identity with certificateChain := Array.replicate 11 identity.certificateChain[0]! },
        "between 1 and 10 certificates")] do
    let rejection ← try
        let server ← Grpc.Server.serveTls Registry.empty invalid { address }
        Grpc.Server.shutdown server
        Grpc.Server.wait server
        pure "listener accepted invalid legacy credentials"
      catch err => pure (toString err)
    expect (rejection.contains expected) s!"unexpected TLS validation: {rejection}"

private def rawTlsServerConfig : IO _root_.Tls.Server.Config := do
  let identity ← tlsIdentity
  pure {
    serverRandom := ← HaclStar.Random.bytes 32
    x25519Private := ← HaclStar.Random.sampleX25519Private
    certificateChain := identity.certificateChain
    signingKey := .ed25519 identity.signingKey
    alpnProtocols := ["h2"]
  }

private def rawTlsClientConfig : IO _root_.Tls.Client.Config := do
  pure {
    clientRandom := ← HaclStar.Random.bytes 32
    x25519Private := ← HaclStar.Random.sampleX25519Private
    legacySessionId := ← HaclStar.Random.bytes 32
    serverName := some "localhost"
    alpnProtocols := #["h2"]
    requireAlpn := true
  }

def rawTlsClientHello : IO ByteArray := do
  let config ← rawTlsClientConfig
  match _root_.Tls.Client.start config with
  | .ok output => pure output.wireBytes
  | .error err => throw (IO.userError s!"could not construct raw ClientHello: {repr err}")

/-- A raw TLS peer: a real TLS 1.3 handshake with ALPN "h2", and nothing above it,
so this test drives HTTP/2 by hand exactly as the plaintext tests do. -/
def connectRawTls (server : Grpc.Server.Instance) : IO _root_.Http2.Tls.ClientSession := do
  let socket ← Std.Async.TCP.Socket.Client.mk
  (socket.connect server.localAddress).block
  socket.noDelay
  let config ← rawTlsClientConfig
  let (session, handshakeLeftover) ←
    Std.Async.Async.block
      (_root_.Http2.Tls.ClientSession.establishWithLeftover socket config 16384)
  -- This server never sends 0.5-RTT application data, so callers may treat the
  -- socket as the sole frame source; fail loudly if that ever changes.
  unless handshakeLeftover.isEmpty do
    throw (IO.userError "unexpected TLS application bytes coalesced with the server flight")
  pure session

partial def readTlsFramesUntilFromSession (session : _root_.Http2.Tls.ClientSession)
    (state : ReadHttp2FrameState) (done : Array _root_.Http2.Frame -> Bool) :
    IO ReadHttp2FrameState := do
  if done state.frames then
    pure state
  else
    if ← session.peerClosed then return state
    match ← (session.socket.recv? 8192).block with
    | none =>
        session.receiveEOF
        pure state
    | some raw =>
        match ← session.feedInbound raw with
        | none => pure state
        | some plaintext =>
            let decoded ← expectStatusOk (_root_.Http2.Frame.decodeChunk state.decoder plaintext)
            readTlsFramesUntilFromSession session
              { decoder := { buffered := decoded.buffered },
                frames := state.frames.append decoded.frames }
              done

def readTlsFramesUntil (session : _root_.Http2.Tls.ClientSession) (state : ReadHttp2FrameState)
    (done : Array _root_.Http2.Frame -> Bool) (message : String) : IO ReadHttp2FrameState := do
  let readTask ← IO.asTask (readTlsFramesUntilFromSession session state done)
  match ← awaitTaskWithin readTask observeTimeoutMs with
  | some result =>
      unless done result.frames do
        throw (IO.userError (message ++ " (peer closed first)"))
      pure result
  | none =>
      IO.cancel readTask
      throw (IO.userError message)

def expectTlsClientOk {α} (result : Except _root_.Tls.Client.Error α) (message : String) :
    IO α :=
  match result with
  | .ok value => pure value
  | .error err => throw (IO.userError s!"{message}: {err}")

/-- Feed server handshake flights until the client is connected, but do NOT send
the final client flight (CCS + Finished): return it with the connected state so
the caller controls what shares its transport chunk. -/
partial def completeTlsHandshakeKeepingFlight (socket : Std.Async.TCP.Socket.Client)
    (state : _root_.Tls.Client.State) : IO (_root_.Tls.Client.State × ByteArray) := do
  let some chunk ← (socket.recv? 8192).block
    | throw (IO.userError "server closed during the coalescing-test handshake")
  let output ← expectTlsClientOk (_root_.Tls.Client.feed state chunk)
    "coalescing-test handshake feed"
  if output.state.connected then
    pure (output.state, output.wireBytes)
  else do
    unless output.wireBytes.isEmpty do
      (socket.send output.wireBytes).block
    completeTlsHandshakeKeepingFlight socket output.state

partial def readCoalescedTestFrames (socket : Std.Async.TCP.Socket.Client)
    (state : _root_.Tls.Client.State) (decode : ReadHttp2FrameState)
    (done : Array _root_.Http2.Frame -> Bool) : IO ReadHttp2FrameState := do
  if done decode.frames then
    pure decode
  else
    match ← (socket.recv? 8192).block with
    | none => pure decode
    | some raw =>
        let output ← expectTlsClientOk (_root_.Tls.Client.feed state raw)
          "coalescing-test application feed"
        let decoded ← expectStatusOk (_root_.Http2.Frame.decodeChunk decode.decoder output.plaintext)
        readCoalescedTestFrames socket output.state
          { decoder := { buffered := decoded.buffered },
            frames := decode.frames.append decoded.frames }
          done

/-- A fast client's HTTP/2 preface routinely rides in the same transport chunk as
its TLS Finished flight (the kernel coalesces the two back-to-back writes).  The
server decrypts those application bytes while still inside its handshake loop, so
losing them desynchronizes the connection at its very first frame — the failure
surfaces as `invalid HTTP/2 client connection preface`.  Drive the handshake by
hand so Finished, preface, SETTINGS, and a PING are one `send`, then require the
PING ack and no GOAWAY. -/
def testTlsCoalescedPrefaceAfterFinished : IO Unit := do
  let server ← Grpc.Server.serveTls Registry.empty (← tlsIdentity)
    { address := Grpc.Server.loopback 0 }
  let socket ← Std.Async.TCP.Socket.Client.mk
  (socket.connect server.localAddress).block
  socket.noDelay
  let config ← rawTlsClientConfig
  let hello ← expectTlsClientOk (_root_.Tls.Client.start config) "coalescing-test ClientHello"
  (socket.send hello.wireBytes).block
  let (state, finishedFlight) ← completeTlsHandshakeKeepingFlight socket hello.state
  let pingPayload := ByteArray.mk (Array.replicate 8 7)
  let ping ← expectStatusOk (_root_.Http2.Ping.frame pingPayload)
  let pingWire ← expectStatusOk (_root_.Http2.Frame.encode ping)
  let appBytes := (_root_.Http2.connectionPreface.append (← clientSettingsWire false)).append pingWire
  let sealed ← expectTlsClientOk (_root_.Tls.Client.sealApplication state appBytes)
    "coalescing-test seal"
  (socket.send (finishedFlight.append sealed.wireBytes)).block
  let donePingAck (frames : Array _root_.Http2.Frame) : Bool :=
    frames.any _root_.Http2.Ping.isAck || hasGoAway frames
  let readTask ← IO.asTask (readCoalescedTestFrames socket sealed.state {} donePingAck)
  let frames ← match ← awaitTaskWithin readTask observeTimeoutMs with
    | some result => pure result.frames
    | none =>
        IO.cancel readTask
        -- Half-close so the reader's parked recv observes the server teardown
        -- instead of pinning a worker (and the process) past the failure.
        try (socket.shutdown).block catch _ => pure ()
        try discard <| awaitTaskWithin readTask 1000 catch _ => pure ()
        throw (IO.userError "coalesced preface: no PING ack within the observation window")
  expect (!hasGoAway frames)
    "a preface coalesced behind TLS Finished must not be treated as a protocol error"
  expect (frames.any _root_.Http2.Ping.isAck)
    "the server must answer the PING that rode in with the TLS Finished chunk"
  Grpc.Server.shutdown server
  Grpc.Server.wait server

/-- A connection error over TLS kills the connection, and the GOAWAY naming the
status is sealed through the session so the peer can actually read it.  As in the
plaintext case the offending bytes are a SETTINGS *ack* right after the preface,
which RFC 9113 §3.4 forbids. -/
def testTlsConnectionErrorIsAttributable : IO Unit := do
  let server ← Grpc.Server.serveTls Registry.empty (← tlsIdentity)
    { address := Grpc.Server.loopback 0 }
  let session ← connectRawTls server
  expectEq (← session.alpnSelected) (some "h2") "the TLS peer must negotiate h2"
  session.send (_root_.Http2.connectionPreface.append (← clientSettingsWire true))

  let state ← readTlsFramesUntil session {} hasGoAway
    "TLS connection error did not emit a GOAWAY"
  let goAway ← firstGoAway state.frames
  expectEq goAway.errorCode _root_.Http2.ErrorCode.protocolError
    "the invalid initial TLS SETTINGS acknowledgement must produce PROTOCOL_ERROR"
  expect (((goAwayReason goAway).splitOn "SETTINGS").length > 1)
    ("TLS connection-error GOAWAY must carry the failing status, got: " ++ goAwayReason goAway)
  expectPeerClosed session.socket "TLS connection error did not retire the socket"

  waitUntil "TLS connection error was not recorded on the server" observeTimeoutMs do
    pure ((← closeCauses server).any isProtocolError)
  let recorded ← Grpc.Server.closedConnections server
  match recorded.find? (fun closed => isProtocolError closed.cause) with
  | none => throw (IO.userError "expected a recorded protocol-error close over TLS")
  | some closed =>
      expectEq closed.cause.describe (goAwayReason goAway)
        "the recorded TLS cause and the cause the peer was told must agree"
  Grpc.Server.shutdown server
  Grpc.Server.wait server

/-- The unary reply fits the HTTP/2 window, but TLS rejects the committed batch.
All open calls must see EOF while the connection still owns a blocked user callback,
even if a reset blocked the reader and forced stop already fired. -/
private def testOversizedTlsResponse (stopDuringReset : Bool) : IO Unit := do
  let method : MethodName := { service := "grpc.tls.test.EchoService", method := "Oversized" }
  let replyStarted ← IO.mkRef false
  let releaseReply ← IO.mkRef (!stopDuringReset)
  let registry ← IO.ofExcept <| (Registry.empty.withResponseCompression false).registerUnary method fun _ => do
    replyStarted.set true
    neverReturningStreamCancel releaseReply
    pure { status := Status.ok, data := ByteArray.mk (Array.replicate 8192 7) }
  let stream := { method with method := "UncooperativeStream" }
  let recvStarted ← IO.mkRef false
  let cancelCount ← IO.mkRef 0
  let release ← IO.mkRef false
  let registry ← IO.ofExcept <| registry.registerServerStreaming stream fun _ => do
    pure {
      messages := {
        recv? := uncooperativeResponseWait recvStarted release
        cancel := do
          cancelCount.modify (· + 1)
          neverReturningStreamCancel release
      }
      status := Status.ok
    }
  let server ← Grpc.Server.serveTls registry (← tlsIdentity) {
    address := Grpc.Server.loopback 0
    writerLimits := { maxBytes := 2048 }
  }
  let client ← Client.connectTls { address := server.localAddress } {
    serverName := some "localhost"
    trustAnchorsPEM := some (← IO.FS.readFile "Test/Fixtures/Tls/server_cert.pem")
  }
  try
    let blocked ← expectStatusOk (← Std.Async.Async.block (Client.start client stream.path))
    discard <| expectStatusOk (← Std.Async.Async.block (blocked.send .empty))
    discard <| expectStatusOk (← Std.Async.Async.block blocked.closeSend)
    let waiting ← Std.Async.Async.toIO blocked.finish
    waitUntil "TLS response stream did not enter recv" observeTimeoutMs recvStarted.get
    let other ← expectStatusOk (← Std.Async.Async.block (Client.start client method.path))
    let pending ← Std.Async.Async.toIO other.finish
    let unary ← Std.Async.Async.toIO (Client.call client method.path .empty)
    if stopDuringReset then
      waitUntil "unary dispatch did not start" observeTimeoutMs replyStarted.get
      Std.Async.Async.block blocked.cancel
      waitUntil "RST_STREAM did not enter the cancel callback" observeTimeoutMs do
        pure ((← cancelCount.get) > 0)
      let [connection] := (← Grpc.Http2.Server.activeConnectionSnapshot server).toList
        | throw (IO.userError "missing TLS connection during reset")
      let some session ← connection.tlsSession.get
        | throw (IO.userError "missing TLS session during reset")
      -- Hold the response between the HTTP/2 commit and TLS admission.
      session.state.atomically do
        releaseReply.set true
        waitUntil "oversized response did not commit" observeTimeoutMs do
          connection.stateMutex.atomically do
            pure ((← get).protocol.streams.any (·.sentTrailers))
        Grpc.Http2.Server.forceStopActiveConnections server
        expect (← connection.stopToken.isCancelled) "forced stop did not fire"
        -- Let stop continuations run before the in-flight send resumes.
        expect (← awaitTaskWithin unary 20).isNone "RPC settled before TLS admission"
        expect (← session.writerFailure?).isNone "TLS failure preceded forced stop"
      waitUntil "committed response did not fail TLS admission" observeTimeoutMs do
        pure ((← session.writerFailure?).map toString ==
          some "TLS application write exceeds writer byte bound")
    else
      waitUntil "TLS failure did not start response cancellation" observeTimeoutMs do
        pure ((← cancelCount.get) > 0)
    let some (.error status) ← awaitTaskWithin unary observeTimeoutMs
      | throw (IO.userError "oversized TLS reply stranded or completed the RPC")
    expectEq status.code .unavailable "oversized reply must fail the transport"
    for (task, reset) in #[(pending, false), (waiting, stopDuringReset)] do
      let some (.error failure) ← awaitTaskWithin task observeTimeoutMs
        | throw (IO.userError "TLS write failure stranded a concurrent stream")
      if reset then
        expectEq failure.code .cancelled "local reset lost its cancellation status"
      else
        expectEq failure.messageD status.messageD "open streams saw different transport failures"
    expectEq (← activeConnectionCount server) 1 "lost the blocked TLS connection"
    let [owner] := (← Grpc.Http2.Server.connectionTaskSnapshot server).toList
      | throw (IO.userError "lost the owner of the blocked TLS cancellation callback")
    expect (!(← IO.hasFinished owner.task)) "TLS owner detached its cancellation callback"
    release.set true
    waitUntil "TLS write failure did not retire the server connection" observeTimeoutMs do
      pure ((← activeConnectionCount server) == 0)
    match stopDuringReset, (← closeCauses server).toList with
    | true, [.serverShutdown] => pure ()
    | false, [.transportError reason] =>
        expect (reason.contains "TLS application write exceeds writer byte bound")
          s!"TLS write failure lost its cause: {reason}"
    | _, causes => throw (IO.userError s!"unexpected TLS close causes: {repr causes}")
  finally
    releaseReply.set true
    release.set true
    Std.Async.Async.block (Client.close client)
    Grpc.Server.shutdown server
    Grpc.Server.wait server
  expectEq (← cancelCount.get) 1 "TLS cancellation callback must run exactly once"
  expectEq (← ownedConnectionCount server) 0 "released TLS callback left a retained owner"

/-- Only authenticated close_notify is a clean peer close. A bare TCP FIN
truncates TLS even at a complete HTTP/2 frame boundary. -/
def testTlsPeerCloseIsAttributable (sendNotify : Bool) : IO Unit := do
  let server ← Grpc.Server.serveTls Registry.empty (← tlsIdentity)
    { address := Grpc.Server.loopback 0 }
  let session ← connectRawTls server
  (session.sendAcknowledged (_root_.Http2.connectionPreface.append (← clientSettingsWire false))).block
  let _ ← readTlsFramesUntil session {} (fun frames => frames.size > 0)
    "TLS server did not send its preface"
  if sendNotify then
    -- Keep TCP writable until the server retires on the alert alone.
    session.closeNotify
  else
    session.abort
    session.socket.shutdown.block

  waitUntil "TLS peer close was not recorded on the server" observeTimeoutMs do
    pure (!(← Grpc.Server.closedConnections server).isEmpty)
  let causes ← closeCauses server
  match causes.toList with
  | [.peerClosed] => expect sendNotify "TLS truncation was recorded as a clean peer close"
  | [.transportError message] =>
      expect (!sendNotify && message.contains (toString _root_.Tls.Server.Error.unexpectedEOF))
        s!"unexpected TLS close error: {message}"
  | _ => throw (IO.userError "unexpected TLS close cause")
  expectPeerClosed session.socket
    "TLS server did not answer close_notify/peer half-close with a local FIN"
  if sendNotify then session.close.block
  Grpc.Server.shutdown server
  Grpc.Server.wait server

/-- Seal the alert under the application write keys installed by server Finished.
The normal server close API waits for client Finished, which would force a
second transport read on the client. -/
private partial def sendClosedServerFlight (socket : Std.Async.TCP.Socket.Client)
    (state : _root_.Tls.Server.State) : Std.Async.Async Unit := do
  let some chunk ← socket.recv? 8192 | throw (IO.userError "missing TLS ClientHello")
  let output ← expectStatusOk (_root_.Tls.Server.feed state chunk)
  if output.state.phase == .waitingClientFinished then
    let some keys := output.state.writeKeys? | throw (IO.userError "missing TLS server write keys")
    let (_, notify) ← expectStatusOk (_root_.Tls.Record.«seal» keys .alert ⟨#[1, 0]⟩)
    socket.send (output.wireBytes ++ notify)
  else
    unless output.wireBytes.isEmpty do socket.send output.wireBytes
    sendClosedServerFlight socket output.state

private def testTlsRejectsClosedHandshake : IO Unit := do
  let config ← rawTlsServerConfig
  let listener ← Std.Async.TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 1
  let peer ← Std.Async.Async.toIO do
    let socket ← listener.accept
    try
      sendClosedServerFlight socket (_root_.Tls.Server.start config)
      pure socket
    catch err =>
      try socket.shutdown catch _ => pure ()
      throw err
  let rejection ← try
      let client ← Std.Async.Async.block (Client.connectTlsAsync { address := ← listener.getSockName } {
        serverName := some "localhost"
        trustAnchorsPEM := some (← IO.FS.readFile "Test/Fixtures/Tls/server_cert.pem")
      })
      Std.Async.Async.block (Client.close client)
      pure "client adopted a closed TLS session"
    catch err => pure (toString err)
  expect (rejection.contains "TLS peer closed session during handshake")
    s!"unexpected result for close_notify coalesced with server Finished: {rejection}"
  let socket ← Std.Async.Async.block (Std.Async.Async.ofAsyncTask peer)
  expectPeerClosed socket "rejected TLS session did not retire its socket"

private def withRawTlsPeer (test : Client.Connection → Std.Async.TCP.Socket.Client →
    _root_.Tls.Server.State → IO Unit) (maxBytes : Nat := 128 * 1024) : IO Unit := do
  let config ← rawTlsServerConfig
  let listener ← Std.Async.TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 1
  let handshake ← Std.Async.Async.toIO do
    let socket ← listener.accept
    let (state, _) ← _root_.Http2.Tls.serverHandshake socket config
    pure (socket, state)
  let client ← Client.connectTls {
    address := ← listener.getSockName
    writerLimits := { maxBytes }
  } {
    serverName := some "localhost"
    trustAnchorsPEM := some (← IO.FS.readFile "Test/Fixtures/Tls/server_cert.pem")
  }
  try
    let (socket, state) ← Std.Async.Async.block (Std.Async.Async.ofAsyncTask handshake)
    test client socket state
  finally
    Std.Async.Async.block (Client.close client)

/-- Force the socket read to win selection. Hold the connection lock until
the session has consumed close_notify and published a synchronous send error,
so the reader has to check again before committing the close cause. -/
private def testTlsWriterFailureBeforePeerClose : IO Unit :=
  withRawTlsPeer fun client socket state => do
    let some session := client.tls | throw (IO.userError "missing client TLS session")
    let notify ← expectStatusOk (_root_.Tls.Server.closeNotify state)
    waitUntil "preface did not drain" observeTimeoutMs do
      pure ((← client.writerBudget.snapshot).items == 0)
    let error ← client.state.atomically do
      (socket.send notify.wireBytes).block
      waitUntil "client did not consume close_notify" observeTimeoutMs session.peerClosed
      try session.send ⟨Array.replicate (client.config.writerLimits.maxBytes + 1) 0⟩
      catch _ => pure ()
      let some error ← session.writerFailure?
        | throw (IO.userError "TLS writer did not publish its synchronous failure")
      pure error
    waitUntil "TLS client did not retire" observeTimeoutMs (Client.backgroundTasksFinished client)
    let some status := (← client.state.atomically get).dead
      | throw (IO.userError "missing TLS terminal status")
    expectEq ((← client.writerFailure.get).map toString) (some (toString error))
      "reader did not publish the TLS failure to the shared writer slot"
    expectEq status.messageD (toString error) "close_notify masked the TLS writer failure"
    expectPeerClosed socket "writer-failed TLS client did not close its socket"

private def earlyResponse (streamId : Nat) (code : Code) (withMessage := false) : IO ByteArray := do
  let frame := fun (frameType : _root_.Http2.FrameType) (flags : UInt8) (payload : ByteArray) =>
    ({ header := { length := payload.size, streamId, frameType, flags }, payload } : _root_.Http2.Frame)
  let endHeaders := _root_.Http2.FrameFlag.endHeaders
  let endStream := endHeaders ||| _root_.Http2.FrameFlag.endStream
  unless withMessage do
    let (payload, _) ← expectStatusOk <| _root_.Http2.Hpack.encodeHeaderBlock {}
      (Headers.responseHeaders.insert "grpc-status" code.toHeaderValue)
    return ← expectStatusOk <| _root_.Http2.Frame.encode (frame .headers endStream payload)
  -- A complete unary response would succeed if the writer were allowed to run.
  let (headers, hpack) ← expectStatusOk <| _root_.Http2.Hpack.encodeHeaderBlock {} Headers.responseHeaders
  let data ← expectStatusOk <| Message.encode { data := "reply".toUTF8 }
  let (trailers, _) ← expectStatusOk <| _root_.Http2.Hpack.encodeHeaderBlock hpack
    (Headers.trailers { code })
  expectStatusOk <| _root_.Http2.Frame.encodeBatch #[
    frame .headers endHeaders headers, frame .data 0 data, frame .headers endStream trailers]

/-- Keep TLS stalled through the managed owner's join, including the check
that its ACK registrations have gone away while its bytes are still queued. -/
private def testStalledUnary (expected : UnaryCall.Error) : IO Unit :=
  withRawTlsPeer fun client _ _ => do
    let some session := client.tls | throw (IO.userError "missing client TLS session")
    let endpoint ← expectStatusOk (Endpoint.parse "https://localhost")
    let method : MethodName := { service := "grpc.tls.test.EchoService", method := "Echo" }
    let codec := fun bytes => (Except.ok bytes : Except Unit ByteArray)
    let token ← Cancellation.create
    let timeout := if expected == .localDeadlineExceeded then 100 else 10000
    let code := match expected with | .rpc status _ => status.code | _ => Code.ok
    let response ← earlyResponse 1 code (withMessage := code == .ok)
    expect (← (Client.processInboundChunk client (← clientSettingsWire false)).block)
      "could not process peer SETTINGS"
    waitUntil "preface did not drain" observeTimeoutMs do
      pure ((← client.writerBudget.snapshot).items == 0)
    session.state.atomically do
      let instant := (← MonoInstantNs.now).add (.ofMilliseconds timeout)
      let pending ← Std.Async.Async.toIO <| UnaryCall.unaryCancellableWithPermit client
        { endpoint } token.signal (pure (some instant)) method codec codec "request".toUTF8
      waitUntil "unary request did not half-close" observeTimeoutMs do
        let state ← client.state.atomically get
        pure (state.protocol.streams.any (·.phase == .halfClosedLocal))
      expect (← (Client.processInboundChunk client response).block) "early response failed"
      if code == .ok then
        -- Finish may already have taken the record. Exercise cancellation
        -- even in that case, so premature removal fails at the owner join.
        waitUntil "owner did not consume the early response" observeTimeoutMs do
          let state ← client.state.atomically get
          pure (state.calls.all fun c => c.trailers.isSome && c.inbound.isEmpty)
        expect (!(← IO.hasFinished pending)) "early OK bypassed the stalled writer"
        expect ((← Client.TestSupport.pendingAcknowledgements client) > 0) "no pending request ACK"
      if expected == .ownerCancelled then token.cancel
      let some (.error actual) ← awaitTaskWithin pending 500
        | throw (IO.userError s!"stalled writer blocked or masked {repr expected}")
      expectEq actual expected s!"expected {repr expected}, got {repr actual}"
      expect (← client.state.atomically do pure (← get).calls.isEmpty) "owner retained the call"
      expectEq (← Client.TestSupport.pendingAcknowledgements client) 0 "owner leaked request ACKs"
      expectEq (← Cancellation.TestSupport.registeredWaiters token) 0 "owner leaked a token waiter"
      expect ((← client.writerBudget.snapshot).items ≥ 3) "request writes did not stay stalled"
      expect (← session.writerFailure?).isNone "writer failure completed the RPC"

/-- A peer OK cannot disarm the raw scope until the final request
acknowledgement settles. Keep that ACK stalled without blocking the reader. -/
private def testStalledRawDeadline : IO Unit :=
  withRawTlsPeer fun client _ _ => do
    let some session := client.tls | throw (IO.userError "missing client TLS session")
    let parent ← Cancellation.create
    expect (← (Client.processInboundChunk client (← clientSettingsWire false)).block)
      "could not process peer SETTINGS"
    waitUntil "preface did not drain" observeTimeoutMs do
      pure ((← client.writerBudget.snapshot).items == 0)
    session.state.atomically do
      let options : Client.CallOptions := {
        timeout := some "400m", scope := { cancellation := some parent.signal } }
      let call ← expectStatusOk (← (Client.start client "/grpc.tls.test.EchoService/Echo" options).block)
      discard <| expectStatusOk (← (call.send "request".toUTF8).block)
      discard <| expectStatusOk (← call.closeSend.block)
      expect (← (Client.processInboundChunk client (← earlyResponse call.streamId .ok)).block)
        "early peer OK failed"
      let pending ← Std.Async.Async.toIO call.finish
      expect ((← Client.TestSupport.pendingAcknowledgements client) > 0)
        "provisional OK lost the pending ACK"
      let some (.error status) ← awaitTaskWithin pending 1500
        | throw (IO.userError "early OK disabled the raw deadline")
      expectEq status Deadline.exceededStatus "stalled ACK lost raw deadline provenance"
      expectEq (← Cancellation.TestSupport.registeredWaiters parent) 0 "raw monitor retained parent"
      expectEq (← Client.TestSupport.pendingAcknowledgements client) 0 "raw deadline leaked an ACK"
      expect (← client.state.atomically do pure (← get).calls.isEmpty) "raw deadline retained a call"

/-- The 2,034-byte DATA and 9-byte END_STREAM fit together. The first
TLS record alone needs 2,056 bytes. Hold the session lock until the reader
has processed early trailers so no write can fail before finish runs. -/
private def testEarlyTrailersBeforeTlsWrite (code : Code) : IO Unit :=
  withRawTlsPeer (maxBytes := 2048) fun client _ _ => do
    let some session := client.tls | throw (IO.userError "missing client TLS session")
    let inbound := fun wire => (Client.processInboundChunk client wire).block
    expect (← inbound (← clientSettingsWire false)) "could not process peer SETTINGS"
    let call ← expectStatusOk (← (Client.start client "/grpc.tls.test.EchoService/Echo").block)
    waitUntil "request headers did not drain" observeTimeoutMs do
      pure ((← client.writerBudget.snapshot).items == 0)
    let trailers ← earlyResponse call.streamId code
    let pending ← session.state.atomically do
      discard <| expectStatusOk (← (call.send ⟨Array.replicate 2020 0⟩).block)
      discard <| expectStatusOk (← call.closeSend.block)
      expectEq (← client.writerBudget.snapshot).bytes 2043 "request did not fit the outer queue"
      expect (← inbound trailers) "could not process early trailers"
      let pending ← Std.Async.Async.toIO call.finish
      if code == .ok then
        expect (!(← IO.hasFinished pending)) "early OK bypassed the writer"
      else
        waitUntil "peer rejection waited for the writer" observeTimeoutMs (IO.hasFinished pending)
      pure pending
    let expected := "TLS application write exceeds writer byte bound"
    waitUntil "request DATA did not fail TLS admission" observeTimeoutMs do
      pure ((← session.writerFailure?).map toString == some expected)
    match ← awaitTaskWithin pending observeTimeoutMs with
    | some (.error failure) =>
        expectEq code .ok "TLS failure masked early peer rejection"
        expectEq failure.messageD expected "early OK lost the TLS failure"
    | some (.ok (status, _, _)) =>
        expect (!status.isOk && status.code == code) "wrong early peer status"
    | none => throw (IO.userError "early trailers stranded finish")
    expect (← client.state.atomically do pure (← get).calls.isEmpty) "finish retained the call"
    waitUntil "request acknowledgements leaked" observeTimeoutMs do
      pure ((← Client.TestSupport.pendingAcknowledgements client) == 0)

/-- Hold the reader at the terminal transition until both writers have
failed. The second error must never replace the first, in either order. -/
private def testFirstWriterFailure (outerFirst : Bool) : IO Unit :=
  withRawTlsPeer (maxBytes := 2048) fun client _ _ => do
    let some session := client.tls | throw (IO.userError "missing client TLS session")
    let .ok call ← (Client.start client "/grpc.tls.test.EchoService/Echo").block
      | throw (IO.userError "could not open pending call")
    waitUntil "request headers did not drain" observeTimeoutMs do
      pure ((← client.writerBudget.snapshot).items == 0)
    let bytes := ByteArray.mk (Array.replicate (client.config.writerLimits.maxBytes + 1) 0)
    let outer := "gRPC writer queue capacity exceeded"
    let inner := "TLS application write exceeds writer byte bound"
    let failOuter : IO Unit := do
      let .error _ ← Client.TestSupport.enqueueAcknowledged client bytes
        | throw (IO.userError "oversized queue item was accepted")
    let failInner : IO Unit := do
      try session.send bytes catch _ => pure ()
      expectEq ((← session.writerFailure?).map toString) (some inner)
        "TLS writer did not report its byte bound"
    client.state.atomically do
      if outerFirst then
        failOuter
        failInner
      else
        failInner
        failOuter
    let expected := if outerFirst then outer else inner
    let pending ← Std.Async.Async.toIO call.finish
    let some (.error status) ← awaitTaskWithin pending observeTimeoutMs
      | throw (IO.userError "writer failures did not fail pending call")
    expectEq status.messageD expected s!"RPC reported the wrong writer failure: {status.messageD}"
    expectEq ((← client.writerFailure.get).map toString) (some expected)
      "client did not retain the first writer failure"

/-- Pause the second enqueue after budget rejection, before it can poison
the writer. Let TLS fail the first queued write and drive retirement. -/
private def testOverlappingWriterFailures : IO Unit :=
  withRawTlsPeer (maxBytes := 2048) fun client _ _ => do
    let some session := client.tls | throw (IO.userError "missing client TLS session")
    let .ok call ← (Client.start client "/grpc.tls.test.EchoService/Echo").block
      | throw (IO.userError "could not open pending call")
    waitUntil "request headers did not drain" observeTimeoutMs do
      pure ((← client.writerBudget.snapshot).items == 0)
    let (ticket, rejected) ← session.state.atomically do
      let .ok ticket ← Client.enqueueBytesAcknowledged client ⟨Array.replicate 2034 0⟩
        | throw (IO.userError "first write did not fit the outer queue")
      let .error rejected ← Client.reserveWriterBytes client 15
        | throw (IO.userError "second write exceeded the outer budget but was accepted")
      expectEq (← client.writerBudget.snapshot).rejected 1 "missing outer rejection"
      expect (← session.writerFailure?).isNone "TLS writer ran before outer rejection"
      pure (ticket, rejected)
    let expected := "gRPC writer queue capacity exceeded"
    expectEq (toString rejected) expected "unexpected first failure"
    waitUntil "queued write did not fail TLS admission" observeTimeoutMs do
      pure ((← session.writerFailure?).map toString ==
        some "TLS application write exceeds writer byte bound")
    let pending ← Std.Async.Async.toIO call.finish
    let some (.error status) ← awaitTaskWithin pending observeTimeoutMs
      | throw (IO.userError "overlapping writer failures did not fail pending call")
    expectEq status.messageD expected "later TLS failure masked the earlier outer rejection"
    let ack ← Std.Async.Async.toIO (Client.awaitOutboundTicket ticket)
    let some (.error failure) ← awaitTaskWithin ack observeTimeoutMs
      | throw (IO.userError "overlapping writer failures stranded the first ACK")
    expectEq failure.messageD expected "ACK lost the first writer failure"
    discard <| Client.poisonWriter client rejected

/-- Delay the second DATA reservation after preflight. The first DATA then
fails TLS admission before the outer budget can reject the second one. -/
private def testTlsFailureDuringReservation : IO Unit :=
  withRawTlsPeer (maxBytes := 2048) fun client _ _ => do
    let some session := client.tls | throw (IO.userError "missing client TLS session")
    let call ← expectStatusOk (← (Client.start client "/grpc.tls.test.EchoService/Echo").block)
    waitUntil "request headers did not drain" observeTimeoutMs do
      pure ((← client.writerBudget.snapshot).items == 0)
    let expected := "TLS application write exceeds writer byte bound"
    let blocked ← session.state.atomically do
      discard <| expectStatusOk (← (call.send ⟨Array.replicate 2020 0⟩).block)
      let blocked ← IO.asTask (prio := .dedicated) do
        client.writerBudget.state.atomically do
          expectEq (← get).bytes 2034 "first DATA was not charged"
          -- Reject even if the first write releases its charge first.
          let second ← IO.asTask (prio := .dedicated) (call.send ⟨Array.replicate 2048 0⟩).block
          waitUntil "TLS did not fail during the second reservation" observeTimeoutMs do
            pure ((← session.writerFailure?).map toString == some expected)
          expectEq (← get).rejected 0 "outer rejection preceded TLS failure"
          pure second
      waitUntil "second send did not enter admission" observeTimeoutMs do
        pure (← client.writerAdmission.tryAtomically (pure ())).isNone
      pure blocked
    let some second ← awaitTaskWithin blocked observeTimeoutMs
      | throw (IO.userError "TLS failure did not release the budget lock")
    let some (.error failure) ← awaitTaskWithin second observeTimeoutMs
      | throw (IO.userError "second send hung or succeeded after TLS failure")
    expectEq (← client.writerBudget.snapshot).rejected 1 "second send bypassed budget rejection"
    let some (.error status) ← awaitTaskWithin (← Std.Async.Async.toIO call.finish) observeTimeoutMs
      | throw (IO.userError "overlapping TLS failure did not fail finish")
    expectEq status.messageD expected "outer rejection masked TLS failure in finish"
    expectEq failure.messageD expected "outer rejection masked TLS failure in send"
    expectEq ((← client.writerFailure.get).map toString) (some expected) "lost first TLS failure"

/-- A gRPC client must process the final SETTINGS before a coalesced close_notify
and retire without waiting for FIN. Without the alert it must report truncation. -/
def testTlsClientEndOfStream (sendNotify : Bool) : IO Unit :=
  withRawTlsPeer fun client socket state => do
    let path := "/grpc.tls.test.EchoService/Echo"
    let unary ← Std.Async.Async.toIO (Client.call client path .empty)
    let finishing ← Std.Async.Async.toIO (Client.serverStreaming client path .empty)
    waitUntil "requests did not half-close" observeTimeoutMs do
      let observed ← client.state.atomically get
      pure ((observed.protocol.streams.filter (·.phase == .halfClosedLocal)).size == 2)
    -- The peer never grants more flow-control credit. This call must still
    -- be inside send when the other two calls are waiting for responses.
    let sending ← Std.Async.Async.toIO
      (Client.callRaw client path #[⟨Array.replicate 65536 0⟩])
    waitUntil "request did not exhaust the connection window" observeTimeoutMs do
      let observed ← client.state.atomically get
      pure (observed.protocol.outboundConnectionWindow == 0 &&
        (← client.writerBudget.snapshot).items == 0)
    let settings ← expectStatusOk (_root_.Tls.Server.sealApplication state (← clientSettingsWire false))
    if sendNotify then
      let notify ← expectStatusOk (_root_.Tls.Server.closeNotify settings.state)
      (socket.send (settings.wireBytes ++ notify.wireBytes)).block
    else
      (socket.send settings.wireBytes).block
      socket.shutdown.block
    waitUntil "TLS client did not retire after peer close" observeTimeoutMs do
      Client.backgroundTasksFinished client
    let observed ← client.state.atomically get
    expect observed.protocol.receivedSettings "TLS client lost the final SETTINGS"
    let some status := observed.dead | throw (IO.userError "TLS client lost the close status")
    expectEq status.code .unavailable "unexpected TLS client close status"
    match ← awaitTaskWithin unary observeTimeoutMs with
    | some (.error failure) =>
        expectEq failure.code .unavailable s!"unexpected unary status: {repr failure.code}"
        expectEq failure.messageD status.messageD "unary call lost the TLS connection failure"
    | some (.ok _) => throw (IO.userError "unary call succeeded without trailers")
    | none => throw (IO.userError "unary call did not finish after TLS close")
    for task in #[finishing, sending] do
      waitUntil "streaming call hung on TLS close" observeTimeoutMs (IO.hasFinished task)
      match task.get with
      | .ok (.error failure) => expectEq failure status "streaming lost the typed transport cause"
      | .ok (.ok _) => throw (IO.userError "streaming call returned an ordinary result on TLS close")
      | .error err => throw (IO.userError s!"streaming transport failure escaped as IO: {err}")
    expect (← client.state.atomically do pure (← get).calls.isEmpty)
      "transport failure left calls behind"
    if sendNotify then
      expectEq status.messageD "connection closed by peer" "client rejected authenticated EOF"
    else
      expect (status.messageD.contains (toString _root_.Tls.Client.Error.unexpectedEOF))
        s!"TLS client lost truncation error: {status.messageD}"
    expectPeerClosed socket "TLS client failed to retire its write side"

/-- The handshake deadline must retire a silent peer while the listener is
still serving, independently of graceful shutdown. -/
private def testTlsSilentHandshakeTimeout : IO Unit := do
  let server ← Grpc.Server.serveTls Registry.empty
    { (← tlsIdentity) with handshakeTimeoutMs := 100 } { address := Grpc.Server.loopback 0 }
  let client ← connectRaw server
  try
    expectPeerClosed client "TLS handshake deadline did not retire a silent socket"
    let causes ← closeCauses server
    match causes.toList with
    | [.transportError message] =>
        expect (message.contains "TLS handshake timed out") s!"unexpected TLS failure: {message}"
    | _ => throw (IO.userError "missing TLS handshake timeout")
  finally
    Grpc.Server.shutdown server
    Grpc.Server.wait server

/-- Shutdown must interrupt a peer that connected but never sent ClientHello;
otherwise the retained handshake task makes `Server.wait` unbounded. -/
def testTlsShutdownCancelsSilentHandshake : IO Unit := do
  let server ← Grpc.Server.serveTls Registry.empty (← tlsIdentity)
    { address := Grpc.Server.loopback 0 }
  let client ← connectRaw server
  waitUntil "silent TLS handshake was not registered" observeTimeoutMs do
    pure ((← activeConnectionCount server) == 1 && (← ownedConnectionCount server) == 1)
  Grpc.Server.shutdown server
  let waitTask ← IO.asTask (Grpc.Server.wait server)
  match ← awaitTaskWithin waitTask observeTimeoutMs with
  | some () => pure ()
  | none =>
      IO.cancel waitTask
      throw (IO.userError "TLS shutdown did not cancel a silent ClientHello peer")
  expectPeerClosed client "silent TLS handshake socket was not retired on shutdown"
  let [.serverShutdown] := (← closeCauses server).toList
    | throw (IO.userError "silent TLS handshake did not record local shutdown")

/-- Observe the send before cancellation, leaving the rest of the multi-megabyte
certificate flight unread and the socket backpressured. -/
private def beginStalledHandshake (client : Std.Async.TCP.Socket.Client) : IO Unit := do
  (client.send (← rawTlsClientHello)).block
  let firstByteTask ← Std.Async.Async.toIO (client.recv? 1)
  let some (some bytes) ← awaitTaskWithin firstByteTask 30000
    | throw (IO.userError "TLS server did not begin its oversized handshake flight")
  expect (!bytes.isEmpty) "TLS server flight started with an empty read"

/-- Exercise the same cancellable handshake as the managed listener, directly:
the synthetic multi-megabyte certificate flight needed to fill the TCP send
buffer would (correctly) fail the listener's pre-bind identity validation. -/
def testTlsShutdownCancelsStalledHandshakeSend : IO Unit := do
  let config ← rawTlsServerConfig
  let flight := { config with certificateChain := Array.replicate 16000 config.certificateChain[0]! }
  let server ← Grpc.Server.bind { address := Grpc.Server.loopback 0 }
  let stop ← Std.CancellationToken.new
  let shutdown ← Std.CancellationToken.new
  let owner ← Std.Async.Async.toIO do
    let socket ← server.socket.accept
    try
      let (session, _) ← Grpc.Tls.ServerConfig.establish socket (pure flight)
        server.config.readSize 30000 stop (some shutdown)
      session.close
      pure "stalled handshake unexpectedly succeeded"
    catch err => pure (toString err)
  let client ← connectRaw server
  try
    beginStalledHandshake client
    discard <| _root_.Http2.CancellationToken.cancel shutdown .shutdown
    let some reason ← awaitTaskWithin owner observeTimeoutMs
      | throw (IO.userError "shutdown hung on an unread TLS handshake flight")
    expect (reason.contains "TLS server handshake cancelled")
      s!"shutdown did not cancel the stalled handshake: {reason}"
    expect (← stop.state.atomically do
      let state ← get
      pure (state.reason.isNone && state.consumers.isEmpty))
      "cancelled handshake retained its registration on the other parent"
  finally
    discard <| _root_.Http2.CancellationToken.cancel shutdown .shutdown
    try (client.shutdown).block catch _ => pure ()

/-- Enter the production accept loop after bind so the synthetic chain can
exercise managed shutdown without relaxing public credential validation. -/
private def testManagedStalledHandshake : IO Unit := do
  let identity ← tlsIdentity
  let listener ← Grpc.Server.bind { address := Grpc.Server.loopback 0 }
  let server ← Grpc.Http2.Server.startTlsListener listener Registry.empty {
    identity with
    certificateChain := Array.replicate 16000 identity.certificateChain[0]!
    handshakeTimeoutMs := 30000
  }
  let client ← connectRaw server
  try
    beginStalledHandshake client
    expectEq (← activeConnectionCount server) 1 "stalled TLS handshake was not registered"
    let [owner] := (← Grpc.Http2.Server.connectionTaskSnapshot server).toList
      | throw (IO.userError "stalled TLS handshake must have exactly one owner")
    Grpc.Server.shutdown server
    let waiting ← IO.asTask (Grpc.Server.wait server (drainTimeoutMs := some 10))
    let some () ← awaitTaskWithin waiting observeTimeoutMs
      | throw (IO.userError "Server.wait hung on an unread TLS handshake flight")
    expectEq (← activeConnectionCount server) 0 "stalled handshake remained active"
    expectEq (← ownedConnectionCount server) 0 "stalled handshake retained its owner"
    let [closed] := (← Grpc.Server.closedConnections server).toList
      | throw (IO.userError "expected exactly one close record for the stalled handshake")
    expectEq closed.id owner.id "stalled handshake close record attributed to another owner"
    let .serverShutdown := closed.cause
      | throw (IO.userError "stalled TLS handshake did not record local shutdown")
    expect (← IO.hasFinished owner.task) "Server.wait lost the stalled handshake owner"
    let .error err := owner.task.get
      | throw (IO.userError "stalled TLS handshake unexpectedly succeeded")
    expect ((toString err).contains "TLS server handshake cancelled")
      s!"managed shutdown did not cancel the stalled handshake: {err}"
  finally
    Grpc.Server.shutdown server
    try (client.shutdown).block catch _ => pure ()

/-- A live TLS connection takes part in graceful shutdown: it is registered, so
`shutdown` reaches it with a GOAWAY(NO_ERROR), `wait` drains it rather than
returning vacuously, and it leaves a `serverShutdown` record behind. -/
def testTlsShutdownDrainsConnections : IO Unit := do
  let server ← Grpc.Server.serveTls Registry.empty (← tlsIdentity)
    { address := Grpc.Server.loopback 0 }
  let session ← connectRawTls server
  session.send (_root_.Http2.connectionPreface.append (← clientSettingsWire false))
  -- The server sends its own preface eagerly. Its ACK proves it has processed
  -- the client's preface and initial SETTINGS before we ask it to drain.
  let afterPreface ← readTlsFramesUntil session {} (·.any _root_.Http2.Settings.isAck)
    "TLS server did not acknowledge the client's initial SETTINGS"

  Grpc.Server.shutdown server
  let state ← readTlsFramesUntil session afterPreface hasGoAway
    "TLS graceful shutdown did not reach the connection with a GOAWAY"
  let goAway ← firstGoAway state.frames
  expectEq goAway.errorCode _root_.Http2.ErrorCode.noError
    "a graceful TLS shutdown GOAWAY must claim NO_ERROR"
  Grpc.Server.wait server

  let causes ← closeCauses server
  expect (causes.any fun cause => match cause with | .serverShutdown => true | _ => false)
    "a TLS connection drained by shutdown must be recorded as serverShutdown"

public def main : IO Unit := do
  IO.println "connection-lifecycle test: cause-carrying teardown"
  IO.println "  keepalive timeout"
  testKeepaliveTimeoutIsAttributable
  IO.println "  plaintext protocol error"
  testConnectionErrorIsAttributable
  IO.println "  plaintext peer close"
  testPeerCloseIsAttributable
  IO.println "  accept-loop observability"
  testAcceptLoopIsObservable
  IO.println "  plaintext writer failure"
  testPlaintextClientWriterFailureWakesReader
  IO.println "  graceful drain wakes blocked readers and respects writer reservations"
  testUnavailableWriter
  testWriterDrainWake
  for reset in [false, true] do testSilentPeerDrain reset
  IO.println "  cooperative nested cancellation ownership"
  testShutdownOwnsCooperativeStreamCancellation
  IO.println "  TLS legacy credential validation"
  testTlsInvalidLegacyIdentity
  IO.println "  TLS initialization rollback"
  testTlsOpeningRollback
  IO.println "  TLS client rejects close_notify with server Finished"
  testTlsRejectsClosedHandshake
  IO.println "  TLS protocol error"
  testTlsConnectionErrorIsAttributable
  IO.println "  oversized TLS response and concurrent stream"
  testOversizedTlsResponse false
  IO.println "  TLS failure after forced stop during blocked stream reset"
  testOversizedTlsResponse true
  IO.println "  TLS close_notify and truncation on both endpoints"
  testTlsWriterFailureBeforePeerClose
  IO.println "  early trailers before TLS request DATA admission"
  for code in [Code.ok, .unauthenticated, .permissionDenied] do
    testEarlyTrailersBeforeTlsWrite code
  IO.println "  stalled unary writer with cancellation, 100 ms deadline and peer status 7"
  testStalledUnary .ownerCancelled
  testStalledUnary .localDeadlineExceeded
  testStalledRawDeadline
  testStalledUnary (.rpc { code := .permissionDenied })
  IO.println "  first writer failure across queue and TLS layers"
  for outerFirst in [true, false] do testFirstWriterFailure outerFirst
  testOverlappingWriterFailures
  testTlsFailureDuringReservation
  for sendNotify in [true, false] do
    testTlsPeerCloseIsAttributable sendNotify
    testTlsClientEndOfStream sendNotify
  IO.println "  TLS coalesced preface after Finished"
  testTlsCoalescedPrefaceAfterFinished
  IO.println "  TLS silent handshake timeout"
  testTlsSilentHandshakeTimeout
  IO.println "  TLS silent handshake shutdown"
  testTlsShutdownCancelsSilentHandshake
  IO.println "  TLS stalled-send handshake shutdown"
  testTlsShutdownCancelsStalledHandshakeSend
  IO.println "  managed TLS stalled-send handshake shutdown"
  testManagedStalledHandshake
  IO.println "  TLS graceful drain"
  testTlsShutdownDrainsConnections
  IO.println "  bounded wait retains uncooperative nested cancellation"
  testFiniteWaitRetainsUncooperativeNestedCancellation
  IO.println "connection lifecycle ok"
