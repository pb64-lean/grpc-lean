import Std.Async.TCP

import Grpc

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
  | some _ => pure ()
  match ← Std.Async.Async.block
      (Client.start connection "/lean.example.proto.NoteService/Echo") with
  | .ok _ => throw (IO.userError "writer-failed connection accepted a new call")
  | .error _ => pure ()

  Std.Async.Async.block (Client.close connection)
  try (peer.shutdown).block catch _ => pure ()

partial def cooperativeResponseWait (started : IO.Ref Bool) : GrpcM (Option ByteArray) := do
  started.set true
  if ← IO.checkCanceled then
    throw (Status.cancelled "response handler cancelled")
  IO.sleep 1
  cooperativeResponseWait started

partial def uncooperativeResponseWait (started release : IO.Ref Bool) :
    GrpcM (Option ByteArray) := do
  started.set true
  if ← release.get then
    throw (Status.cancelled "test released uncooperative response handler")
  IO.sleep 10
  uncooperativeResponseWait started release

partial def neverReturningStreamCancel (release : IO.Ref Bool) : GrpcM Unit := do
  if ← release.get then
    pure ()
  else
    IO.sleep 10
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
  let registry := Registry.empty.registerServerStreamingStream method fun _ => do
    pure {
      messages := {
        recv? := cooperativeResponseWait recvStarted,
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
  let registry := Registry.empty.registerServerStreamingStream method fun _ => do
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

/-- Legacy credentials must fail validation before the listener is published. -/
private def testTlsInvalidLegacyIdentity : IO Unit := do
  let identity ← tlsIdentity
  for invalid in [
      { identity with signingKey := identity.signingKey.extract 0 31 },
      { identity with signingKey := identity.signingKey.push 0 },
      { identity with certificateChain := identity.certificateChain.push .empty }] do
    let rejection ← try
        let server ← Grpc.Server.serveTls Registry.empty invalid { address := Grpc.Server.loopback 0 }
        Grpc.Server.shutdown server
        Grpc.Server.wait server
        pure "listener accepted invalid legacy credentials"
      catch err => pure (toString err)
    expect (rejection.contains "32-byte Ed25519 seed") s!"unexpected TLS validation: {rejection}"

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

/-- A gRPC client must process the final SETTINGS before a coalesced close_notify
and retire without waiting for FIN. Without the alert it must report truncation. -/
def testTlsClientEndOfStream (sendNotify : Bool) : IO Unit := do
  let config ← rawTlsServerConfig
  let listener ← Std.Async.TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 1
  let handshake ← Std.Async.Async.toIO do
    let socket ← listener.accept
    let (state, _) ← _root_.Http2.Tls.serverHandshake socket config
    pure (socket, state)
  let client ← Client.connectTls { address := ← listener.getSockName } {
    serverName := some "localhost"
    trustAnchorsPEM := some (← IO.FS.readFile "Test/Fixtures/Tls/server_cert.pem")
  }
  try
    let (socket, state) ← Std.Async.Async.block (Std.Async.Async.ofAsyncTask handshake)
    let unary ← Std.Async.Async.toIO (Client.call client "/grpc.tls.test.EchoService/Echo" .empty)
    -- Reach the response wait before cutting the transport, so the assertion
    -- exercises the public call's finish path rather than a rejected start.
    waitUntil "unary request did not half-close" observeTimeoutMs do
      let observed ← client.state.atomically get
      pure (observed.protocol.streams.any fun stream => stream.phase == .halfClosedLocal)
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
    if sendNotify then
      expectEq status.messageD "connection closed by peer" "client rejected authenticated EOF"
    else
      expect (status.messageD.contains (toString _root_.Tls.Client.Error.unexpectedEOF))
        s!"TLS client lost truncation error: {status.messageD}"
    expectPeerClosed socket "TLS client failed to retire its write side"
  finally
    Std.Async.Async.block (Client.close client)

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

/-- A more adversarial handshake peer sends ClientHello but never reads.  A
large (still uint24-valid) certificate flight fills the TCP send path.  The stop
token must win against that exact handshake-send task so `Server.wait` reaches
the one owner cleanup path rather than blocking forever or launching a detached
second retirement. -/
def testTlsShutdownCancelsStalledHandshakeSend : IO Unit := do
  let identity ← tlsIdentity
  let some leaf := identity.certificateChain[0]?
    | throw (IO.userError "TLS fixture identity has no leaf certificate")
  -- 16k * (349-byte cert + framing) is about 5.7 MiB: below TLS's uint24
  -- Certificate limit, but beyond Linux's maximum autotuned send buffer.
  let stalledIdentity := {
    identity with certificateChain := Array.replicate 16000 leaf
  }
  let server ← Grpc.Server.serveTls Registry.empty stalledIdentity
    { address := Grpc.Server.loopback 0 }
  let client ← connectRaw server
  (client.send (← rawTlsClientHello)).block
  waitUntil "TLS handshake connection owner was not published" observeTimeoutMs do
    pure ((← activeConnectionCount server) == 1 && (← ownedConnectionCount server) == 1)
  let owner ← match server.connectionTasks with
    | none => throw (IO.userError "TLS server did not expose its owner registry")
    | some ownersMutex => do
        let owners ← ownersMutex.atomically get
        let some owner := owners[0]?
          | throw (IO.userError "TLS handshake owner disappeared before shutdown")
        pure owner
  -- Observe the send itself rather than guessing how long constructing the
  -- oversized certificate flight takes on a loaded runner. Reading one byte
  -- leaves the multi-megabyte flight backpressured while proving that the owner
  -- has entered its handshake-send task before we cancel it.
  let firstByteTask ← IO.asTask ((client.recv? 1).block)
  match ← awaitTaskWithin firstByteTask 30000 with
  | some (some bytes) =>
      expect (!bytes.isEmpty) "TLS server flight started with an empty read"
  | some none =>
      throw (IO.userError "TLS peer closed before sending its server flight")
  | none =>
      IO.cancel firstByteTask
      try (client.shutdown).block catch _ => pure ()
      throw (IO.userError "TLS server did not begin its oversized handshake flight")

  Grpc.Server.shutdown server
  let waitTask ← IO.asTask (Grpc.Server.wait server (drainTimeoutMs := some 10))
  match ← awaitTaskWithin waitTask 10000 with
  | none =>
      IO.cancel waitTask
      throw (IO.userError "Server.wait hung on an unread TLS handshake flight")
  | some () => pure ()

  expectEq (← activeConnectionCount server) 0
    "bounded TLS shutdown returned with an active handshake connection"
  expectEq (← ownedConnectionCount server) 0
    "bounded TLS shutdown returned with a retained handshake owner"
  let records ← Grpc.Server.closedConnections server
  expectEq records.size 1
    "the single handshake owner must produce exactly one close record"
  match owner.task.get with
  | .ok () => throw (IO.userError "stalled TLS handshake owner unexpectedly succeeded")
  | .error err =>
      expect (((toString err).splitOn "handshake send cancelled").length > 1)
        s!"shutdown cancelled a later receive, not the stalled handshake send: {err}"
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

def main : IO Unit := do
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
  IO.println "  cooperative nested cancellation ownership"
  testShutdownOwnsCooperativeStreamCancellation
  IO.println "  TLS legacy credential validation"
  testTlsInvalidLegacyIdentity
  IO.println "  TLS client rejects close_notify with server Finished"
  testTlsRejectsClosedHandshake
  IO.println "  TLS protocol error"
  testTlsConnectionErrorIsAttributable
  IO.println "  TLS close_notify and truncation on both endpoints"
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
  IO.println "  TLS graceful drain"
  testTlsShutdownDrainsConnections
  IO.println "  bounded wait retains uncooperative nested cancellation"
  testFiniteWaitRetainsUncooperativeNestedCancellation
  IO.println "connection lifecycle ok"
