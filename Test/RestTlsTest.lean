module

import Std.Async.TCP

import all Grpc.Tls.Rest
import all Http2.Tls.Session
import Tls.Client

open Grpc.Tls
open _root_.Http2.Tls
open Tls
open Std.Async
open Std.Net

def observeTimeoutMs : Nat := 3000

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

partial def waitUntil (message : String) (remainingMs : Nat) (check : IO Bool) : IO Unit := do
  if ← check then
    pure ()
  else if remainingMs == 0 then
    throw (IO.userError message)
  else
    IO.sleep 1
    waitUntil message (remainingMs - 1) check

partial def drainToEof (client : Std.Async.TCP.Socket.Client) : IO Unit := do
  match ← (client.recv? 8192).block with
  | none => pure ()
  | some _ => drainToEof client

def expectPeerClosed (client : Std.Async.TCP.Socket.Client) (message : String) : IO Unit := do
  let eofTask ← IO.asTask (drainToEof client)
  match ← awaitTaskWithin eofTask observeTimeoutMs with
  | some () => pure ()
  | none =>
      IO.cancel eofTask
      throw (IO.userError message)

/-- JSON REST handler: `GET /health` and `POST /echo` (echoes the request body). -/
def handler : Rest.Handler := fun request => do
  match request.method, request.path with
  | "GET", "/health" =>
      pure { json := "{\"status\":\"ok\",\"tls\":true}" }
  | "POST", "/echo" =>
      let body := String.fromUTF8? request.body |>.getD ""
      pure { json := s!"\{\"echo\":\"{body}\"}" }
  | _, _ =>
      pure { status := 404, reason := "Not Found", json := "{\"error\":\"not found\"}" }

private def freshClientConfig : IO Client.Config := do
  return {
    clientRandom := ← HaclStar.Random.bytes 32
    x25519Private := ← HaclStar.Random.sampleX25519Private
    legacySessionId := ← HaclStar.Random.bytes 32
    serverName := some "localhost"
    alpnProtocols := #["http/1.1"]
    requireAlpn := true
  }

/-- A REST connection must have a clean HTTP/1.1 record boundary before
any request is sent. The handoff shares the handshake's absolute deadline. -/
private def adoptHttp1 (session : ClientSession) (leftover : ByteArray)
    (deadline : Nat) : IO ClientSession := do
  try
    (session.ensureNoUnsolicitedApplicationData leftover deadline).block
    return session
  catch err =>
    session.close.block
    throw err

private def establishHttp1 (socket : TCP.Socket.Client) (config : Client.Config) : IO ClientSession := do
  let deadline := (← IO.monoMsNow) + observeTimeoutMs
  let (session, leftover) ←
    (ClientSession.establishWithLeftover socket config (deadlineMs := some deadline)).block
  adoptHttp1 session leftover deadline

/-- Keep response bytes coalesced with close_notify and reject bare TCP EOF. -/
private def readResponse (session : ClientSession) : IO String := do
  let deadline := (← IO.monoMsNow) + observeTimeoutMs
  let mut response := ByteArray.empty
  repeat
    let some plaintext ← (session.recvApp (deadlineMs := some deadline)).block | break
    response := response.append plaintext
  let some text := String.fromUTF8? response | throw (IO.userError "invalid UTF-8 in REST response")
  return text

def httpsRequest (port : UInt16) (clientConfig : Client.Config) (requestLine : String) : IO String := do
  let socket ← TCP.Socket.Client.mk
  (socket.connect (.v4 { addr := IPv4Addr.ofParts 127 0 0 1, port := port })).block
  let session ← establishHttp1 socket clientConfig
  try
    session.send requestLine.toUTF8
    readResponse session
  finally
    session.close.block

private def expectResponse (actual status body : String) : IO Unit := do
  let expected := s!"HTTP/1.1 {status}\r\nContent-Type: application/json\r\n\
    Content-Length: {body.utf8ByteSize}\r\nConnection: close\r\n\r\n{body}"
  unless actual == expected do
    throw (IO.userError s!"REST expected {repr expected}, got {repr actual}")

def clientWork (port : UInt16) : IO Unit := do
  -- Advertise only X25519MLKEM768 with no initial key share. A successful
  -- REST response requires both a HelloRetryRequest and hybrid key exchange.
  let hybrid := { (← freshClientConfig) with
    offerX25519 := false
    mlkemSeed := some (← HaclStar.Random.sampleMLKEMSeed)
    initialKeyShareGroups := some #[]
    cipherSuites := #[.aes128GcmSha256]
  }
  let health ← httpsRequest port hybrid
    "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
  expectResponse health "200 OK" "{\"status\":\"ok\",\"tls\":true}"
  IO.println "REST-over-TLS GET /health ok"

  -- Offer each NIST group alone to rule out fallback to X25519.
  let p384 := { (← freshClientConfig) with
    offerX25519 := false
    p384Private := some (← HaclStar.Random.sampleScalar .p384)
    cipherSuites := #[.chacha20Poly1305Sha256]
  }
  let bodyText := "hello-rest"
  let echo ← httpsRequest port p384
    s!"POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: {bodyText.utf8ByteSize}\r\nConnection: close\r\n\r\n{bodyText}"
  expectResponse echo "200 OK" "{\"echo\":\"hello-rest\"}"
  IO.println "REST-over-TLS POST /echo ok"

  let p256 := { (← freshClientConfig) with
    offerX25519 := false
    p256Private := some (← HaclStar.Random.sampleScalar .p256)
    cipherSuites := #[.aes256GcmSha384]
  }
  let missing ← httpsRequest port p256
    "GET /nope HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
  expectResponse missing "404 Not Found" "{\"error\":\"not found\"}"
  IO.println "REST-over-TLS 404 ok"

def loopbackEphemeral : SocketAddress :=
  .v4 { addr := IPv4Addr.ofParts 127 0 0 1, port := 0 }

def serverPort (server : Rest.Server) : UInt16 :=
  match server.localAddress with
  | .v4 addr => addr.port
  | .v6 addr => addr.port

def connectRaw (server : Rest.Server) : IO Std.Async.TCP.Socket.Client := do
  let client ← Std.Async.TCP.Socket.Client.mk
  (client.connect server.localAddress).block
  client.noDelay
  pure client

def awaitServerWait (server : Rest.Server) (message : String) : IO Unit := do
  let waitTask ← IO.asTask (Rest.wait server (drainTimeoutMs := some 1000))
  match ← awaitTaskWithin waitTask observeTimeoutMs with
  | some () => pure ()
  | none =>
      IO.cancel waitTask
      throw (IO.userError message)

def hasFailureStage (server : Rest.Server) (stage : Rest.ConnectionFailureStage) : IO Bool := do
  let failures ← Rest.connectionFailures server
  pure (failures.any fun failure => failure.stage == stage)

private def echoRequest (headers : String) (body : String := "abc") : String :=
  s!"POST /echo HTTP/1.1\r\nHost: localhost\r\n{headers}\r\n\r\n{body}"

private def testRequestHead : IO Unit := do
  let head := echoRequest "Content-Length:100\r\nX-Data:\ta:b:c \t"
  let .ok (some (request, 100, offset)) := Rest.parseHead head.toUTF8
    | throw (IO.userError "REST failed to parse Content-Length without a space")
  unless offset + 3 == head.utf8ByteSize && request.headers.contains ("X-Data", "a:b:c") do
    throw (IO.userError "REST misplaced the body or split a colon in a header value")
  let base := echoRequest "X-Large:" ""
  let padding := String.ofList (List.replicate (Rest.maxRequestHeadBytes - base.utf8ByteSize) 'a')
  let exact := (echoRequest ("X-Large:" ++ padding) "").toUTF8
  for n in [1, 2, 3] do
    let cut := exact.size - n
    let .ok none := Rest.parseHead (exact.extract 0 cut)
      | throw (IO.userError "REST rejected a split terminator")
    let .ok (some (_, _, offset)) := Rest.parseHead (exact ++ "body".toUTF8) (cut - 3)
      | throw (IO.userError "REST counted coalesced body bytes against the head limit")
    unless offset == Rest.maxRequestHeadBytes do throw (IO.userError "wrong REST head bound")
  let .error .headTooLarge := Rest.parseHead (echoRequest ("X-Large:x" ++ padding) "").toUTF8
    | throw (IO.userError "REST accepted an oversized complete head")
  let maxHead := echoRequest s!"Content-Length:000{Rest.maxRequestBodyBytes}" ""
  let .ok (some (_, length, _)) := Rest.parseHead maxHead.toUTF8
    | throw (IO.userError "REST rejected the maximum Content-Length")
  unless length == Rest.maxRequestBodyBytes do throw (IO.userError "REST misparsed maximum length")
  for value in ["", "\t", "-1", "+3", "3.0", "0x3", "3e0", "0_3", "3 0", "3x", "３", "3,", ",3",
      "3,,3", "3, 4", "3\r", "3\nContent-Length: 0"] do
    let .error (.badRequest _) := Rest.parseHead (echoRequest s!"Content-Length:{value}").toUTF8
      | throw (IO.userError s!"REST accepted malformed Content-Length {repr value}")

/-- Each framing rejection must reach the wire without reaching the handler,
even when all the bytes of a shorter, conflicting length are already present. -/
private def testRequestFraming (config : Rest.Config) : IO Unit := do
  let calls ← IO.mkRef 0
  let server ← Rest.serve (fun request => do
    calls.modify (· + 1)
    handler request) config loopbackEphemeral
  let send := fun headers => do
    httpsRequest (serverPort server) (← freshClientConfig) (echoRequest headers)
  try
    let missingVersion := "POST /echo\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n"
    expectResponse (← httpsRequest (serverPort server) (← freshClientConfig) missingVersion)
      "400 Bad Request" "{\"error\":\"bad request\"}"
    -- No terminator or EOF. The server must reply once the head budget is spent.
    let oversized := "POST /echo HTTP/1.1\r\nX-Large: " ++
      String.ofList (List.replicate Rest.maxRequestHeadBytes 'a')
    expectResponse (← httpsRequest (serverPort server) (← freshClientConfig) oversized)
      "431 Request Header Fields Too Large" "{\"error\":\"request head too large\"}"
    for headers in ["Content-Length:", "Content-Length: XYZ", "Content-Length: -1",
        "Content-Length:0_3", "Content-Length : 3", "Content-Length 3",
        "Content-Length:3\r\ncOnTeNt-LeNgTh: 100", "Content-Length: 100, 3",
        "Transfer-Encoding:gzip", "Transfer-Encoding:chunked\r\nContent-Length:3",
        "Content-Length:3\r\ntransfer-encoding:\tchunked"] do
      expectResponse (← send headers) "400 Bad Request" "{\"error\":\"bad request\"}"
    for headers in ["Transfer-Encoding:chunked", "TRANSFER-ENCODING:\tgzip, Chunked "] do
      expectResponse (← send headers) "501 Not Implemented" "{\"error\":\"unsupported transfer encoding\"}"
    -- Send only the head and keep the connection open while waiting for the rejection.
    for value in [toString (Rest.maxRequestBodyBytes + 1), "18446744073709551616"] do
      let head := echoRequest s!"Content-Length:{value}" ""
      let .error .payloadTooLarge := Rest.parseHead head.toUTF8
        | throw (IO.userError s!"REST accepted oversized Content-Length {value}")
      let response ← httpsRequest (serverPort server) (← freshClientConfig) head
      expectResponse response "413 Payload Too Large" "{\"error\":\"payload too large\"}"
    unless (← calls.get) == 0 do throw (IO.userError "REST dispatched invalid framing")
    for headers in ["Content-Length:3", "content-length:\t 03 \t",
        "Content-Length:03, 3\r\ncontent-length: 3"] do
      expectResponse (← send headers) "200 OK" "{\"echo\":\"abc\"}"
  finally
    awaitServerWait server "REST did not retire framing test connections"

/-- Stop at the end of a real TLS handshake so tests can control the first
record and the server's record writer independently of TCP packet timing. -/
private def withHandshake (config : Rest.Config)
    (run : ClientSession → TCP.Socket.Client → Server.State → IO Unit) : IO Unit := do
  let listener ← TCP.Socket.Server.mk
  listener.bind loopbackEphemeral
  listener.listen 1
  let socket ← TCP.Socket.Client.mk
  (socket.connect (← listener.getSockName)).block
  let peer ← listener.accept.block
  let cfg ← ServerConfig.fresh "http/1.1" config.certificateChain config.signingKey
    config.identity? config.clientAuth?
  let deadline := some ((← IO.monoMsNow) + observeTimeoutMs)
  let handshake ← Async.toIO (serverHandshake peer cfg (deadlineMs := deadline))
  let (client, initial) ←
    (ClientSession.establishWithLeftover socket (← freshClientConfig) (deadlineMs := deadline)).block
  try
    let (state, leftover) ← handshake.block
    unless initial.isEmpty && leftover.isEmpty do throw (IO.userError "unexpected handshake data")
    run client peer state
  finally
    client.close.block
    try peer.shutdown.block catch _ => pure ()

private def testHttp1Handoff (config : Rest.Config) : IO Unit := do
  let check (record : Server.State → IO ByteArray) (expected : String) (timeoutMs : Nat) :=
    withHandshake config fun client _ state => do
      let initial := (← client.feedInbound (← record state)).getD .empty
      let deadline := (← IO.monoMsNow) + timeoutMs
      let result ← try
          discard <| adoptHttp1 client initial deadline
          pure "accepted"
        catch err => pure (toString err)
      unless result.contains expected do
        throw (IO.userError s!"REST pre-request handoff expected {expected}, got {result}")
  let response (state : Server.State) : IO ByteArray := do
    return (← IO.ofExcept (Server.sealApplication state "HTTP/1.1 200 OK\r\n\r\n".toUTF8)).wireBytes
  check response "unsolicited TLS application data" observeTimeoutMs
  check (fun s => do return (← IO.ofExcept (Server.closeNotify s)).wireBytes) "peer closed" observeTimeoutMs
  check (fun s => do return (← response s).extract 0 2) "timed out" 100

/-- A peer requests a reciprocal KeyUpdate and then stays silent. Fail the
write only once the REST reader has subscribed to the next record wait. -/
private def testControlWriteFailure (config : Rest.Config) : IO Unit := do
  for initial in [ByteArray.empty, (echoRequest "Content-Length:100").toUTF8] do
    withHandshake config fun client socket state => do
      let client ← adoptHttp1 client .empty ((← IO.monoMsNow) + observeTimeoutMs)
      let started ← IO.Promise.new
      let release ← IO.Promise.new
      let outbound ← Std.CloseableChannel.new
      let error := "deliberate REST KeyUpdate write failure"
      let writer ← startWriterWith (fun _ => do
        started.resolve ()
        discard <| Async.ofTask release.result?
        throw (IO.userError error)) outbound {}
      let server : ServerSession := { socket, state := ← Std.Mutex.new state, outbound, writer }
      let stop ← Std.CancellationToken.new
      let invoked ← IO.mkRef false
      let serve := Rest.serveOneRequest server (fun request => do
        invoked.set true
        handler request) config.readSize stop (fun _ _ => pure ())
      try
        let read ← Async.toIO (serve initial)
        let update ← IO.ofExcept (Client.requestKeyUpdate (← client.state.atomically get) true)
        client.state.atomically (set update.state)
        (client.socket.send update.wireBytes).block
        waitUntil "REST did not schedule KeyUpdate" observeTimeoutMs started.isResolved
        waitUntil "REST did not subscribe to writer failure" observeTimeoutMs do
          writer.failureToken.state.atomically do pure (!(← get).consumers.isEmpty)
        release.resolve ()
        waitUntil "REST remained blocked after KeyUpdate failure" observeTimeoutMs (IO.hasFinished read)
        let .error err := read.get | throw (IO.userError "REST read ignored KeyUpdate failure")
        unless toString err == error do throw err
        -- A fully buffered request bypasses recvApp and needs its own check.
        let buffered ← Async.toIO (serve (echoRequest "Content-Length:3").toUTF8)
        let .error err ← IO.wait buffered | throw (IO.userError "REST ignored a failed writer")
        unless toString err == error && !(← invoked.get) do
          throw (IO.userError "REST dispatched after KeyUpdate failure")
      finally
        release.resolve ()
        discard <| Http2.CancellationToken.cancel stop
        server.close.block

/-- Idle handshakes expire without shutting down the listener. -/
def testSilentHandshakeTimeout (config : Rest.Config) : IO Unit := do
  let server ← Rest.serve handler { config with handshakeTimeoutMs := 100 } loopbackEphemeral
  let client ← connectRaw server
  try
    expectPeerClosed client "REST handshake deadline did not retire a silent socket"
    let failures ← Rest.connectionFailures server
    unless failures.any (fun f => f.stage == .handshake && f.message.contains "TLS handshake timed out") do
      throw (IO.userError s!"missing REST handshake timeout: {repr failures}")
    -- The accept loop alone still waits on this long-lived listener.
    waitUntil "expired REST handshake retained a shutdown waiter" observeTimeoutMs do
      server.shutdownToken.state.atomically do
        let state ← get
        return state.reason.isNone && state.consumers.toArray.size == 1
  finally
    awaitServerWait server "REST server did not join the expired handshake"

/-- An accepted peer that never sends ClientHello is still owned by the server;
shutdown interrupts its handshake, `wait` joins it, and the peer sees our FIN. -/
def testShutdownCancelsSilentHandshake (config : Rest.Config) : IO Unit := do
  let server ← Rest.serve handler config loopbackEphemeral
  let client ← connectRaw server
  waitUntil "REST handshake was not registered" observeTimeoutMs do
    pure ((← Rest.activeConnectionCount server) == 1)
  Rest.shutdown server
  awaitServerWait server "REST shutdown did not join a silent TLS handshake"
  expectPeerClosed client "REST silent-handshake socket was not retired"
  if ← hasFailureStage server .handshake then
    throw (IO.userError "REST shutdown was recorded as a handshake failure")
  try (client.shutdown).block catch _ => pure ()

/-- Shutdown also interrupts a completed TLS connection blocked partway through
its declared request body.  No partial request reaches the application handler. -/
def testShutdownCancelsIncompleteRequest (config : Rest.Config) : IO Unit := do
  let invoked ← IO.mkRef false
  let trackedHandler : Rest.Handler := fun request => do
    invoked.set true
    handler request
  let server ← Rest.serve trackedHandler config loopbackEphemeral
  let socket ← connectRaw server
  let clientConfig ← freshClientConfig
  let session ← establishHttp1 socket clientConfig
  session.send
    "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length:100\r\nConnection: close\r\n\r\nabc".toUTF8
  IO.sleep 20
  Rest.shutdown server
  awaitServerWait server "REST shutdown did not join an incomplete request read"
  unless !(← invoked.get) do
    throw (IO.userError "REST shutdown dispatched an incomplete request")
  expectPeerClosed session.socket "REST incomplete-request socket was not retired"
  try Async.block session.close catch _ => pure ()

/-- A short HTTP body and a truncated TLS stream both prevent dispatch, but
only the latter should produce an unauthenticated transport EOF error. -/
def testRejectsTruncatedBodyAtPeerEof (config : Rest.Config) (authenticated : Bool) : IO Unit := do
  let invoked ← IO.mkRef false
  let trackedHandler : Rest.Handler := fun request => do
    invoked.set true
    handler request
  let server ← Rest.serve trackedHandler config loopbackEphemeral
  let socket ← connectRaw server
  let clientConfig ← freshClientConfig
  let session ← establishHttp1 socket clientConfig
  try
    Async.block (session.sendAcknowledged
      "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length:100\r\nConnection: close\r\n\r\nabc".toUTF8)
    if authenticated then
      -- A close_notify must end the server's read even without a TCP FIN.
      session.closeNotify
    else
      session.abort
      Async.block socket.shutdown
    expectPeerClosed session.socket "REST truncated-request socket was not retired after peer EOF"
  finally
    Async.block session.close
    awaitServerWait server "REST server did not join the rejected truncated request"
  if ← invoked.get then
    throw (IO.userError "REST dispatched a truncated body")
  let expected := if authenticated then "3 of 100" else toString Tls.Server.Error.unexpectedEOF
  let failures ← Rest.connectionFailures server
  unless failures.any (fun f => f.stage == .request && f.message.contains expected) do
    throw (IO.userError s!"expected REST request error containing {expected}, got {repr failures}")

/-- `wait` owns accepted application work too: it cannot report completion while
a handler is still producing the one response that precedes close_notify/FIN. -/
def testWaitJoinsRunningHandler (config : Rest.Config) : IO Unit := do
  let started ← IO.mkRef false
  let release ← IO.mkRef false
  let slowHandler : Rest.Handler := fun _request => do
    started.set true
    while !(← release.get) do IO.sleep 1
    pure { json := "{\"owned\":true}" }
  let server ← Rest.serve slowHandler config loopbackEphemeral
  let socket ← connectRaw server
  let clientConfig ← freshClientConfig
  let session ← establishHttp1 socket clientConfig
  session.send "GET /owned HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".toUTF8
  waitUntil "REST ownership test handler did not start" observeTimeoutMs started.get

  Rest.shutdown server
  let waitTask ← IO.asTask (Rest.wait server (drainTimeoutMs := some 1000))
  IO.sleep 20
  if ← IO.hasFinished waitTask then
    throw (IO.userError "REST wait returned while an accepted handler was still running")
  release.set true
  match ← awaitTaskWithin waitTask observeTimeoutMs with
  | none =>
      IO.cancel waitTask
      throw (IO.userError "REST wait did not join its released handler task")
  | some () => pure ()

  expectResponse (← readResponse session) "200 OK" "{\"owned\":true}"
  try Async.block session.close catch _ => pure ()

/-- A handler exception is visible twice at the intended boundary: the peer gets
a 500 response, while operators can inspect the bounded connection-failure log.
It remains connection-local, so orderly server shutdown still succeeds. -/
def testHandlerFailureObservable (config : Rest.Config) : IO Unit := do
  let failingHandler : Rest.Handler := fun _ =>
    throw (IO.userError "deliberate REST handler failure")
  let server ← Rest.serve failingHandler config loopbackEphemeral
  let response ← httpsRequest (serverPort server) (← freshClientConfig)
    "GET /fails HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
  expectResponse response "500 Internal Server Error" "{\"error\":\"handler failed\"}"
  awaitServerWait server "REST server did not join the failed-handler connection"
  unless ← hasFailureStage server .handler do
    throw (IO.userError "REST handler failure was absent from the connection-failure log")

/-- Send a request, drain the client's FIFO writer while closing its write side,
then wait until the blocked handler owns the connection. `ClientSession.send`
is only an enqueue, so draining before the observation removes a scheduler race
between the test's timeout and delivery of the request. Returning still drops
the final client-side socket reference before the handler is released, making
the subsequent server write fail. -/
def closeClientBeforeResponse (server : Rest.Server) (handlerStarted : IO.Ref Bool) : IO Unit := do
  let socket ← connectRaw server
  let clientConfig ← freshClientConfig
  let session ← establishHttp1 socket clientConfig
  session.send "GET /late-write HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".toUTF8
  -- `close` drains records in FIFO order before its bounded write-side
  -- shutdown, so the complete request precedes close_notify on the wire.
  Async.block session.close
  waitUntil "REST late-writer test handler did not start" observeTimeoutMs handlerStarted.get

/-- A socket error from the record writer remains observable at retirement. -/
def testLateWriterFailureObservable (config : Rest.Config) : IO Unit := do
  let started ← IO.mkRef false
  let release ← IO.mkRef false
  let largeBody := String.fromUTF8! <| ByteArray.mk (Array.replicate (1024 * 1024) 120)
  let delayedHandler : Rest.Handler := fun _ => do
    started.set true
    while !(← release.get) do IO.sleep 1
    pure { json := largeBody }
  let server ← Rest.serve delayedHandler config loopbackEphemeral
  closeClientBeforeResponse server started
  -- Let the peer's close reach the server TCP state before enqueueing a large
  -- response. The server task is still parked in the handler during this delay.
  IO.sleep 250
  release.set true
  waitUntil "REST did not expose the asynchronous TLS record-writer failure"
    observeTimeoutMs (hasFailureStage server .recordWriter)
  awaitServerWait server "REST server did not join the late-writer failure"

/-- Leave the socket open without reading. The response fits the TLS queue but
exceeds the TCP send buffer, so only its acknowledgement reveals a stalled drain. -/
def testStalledResponseObservable (config : Rest.Config) : IO Unit := do
  let body := String.fromUTF8! <| ByteArray.mk (Array.replicate (6 * 1024 * 1024) 120)
  let server ← Rest.serve (fun _ => pure { json := body }) config loopbackEphemeral
  let socket ← connectRaw server
  let session ← establishHttp1 socket (← freshClientConfig)
  try
    Async.block (session.sendAcknowledged "GET /large HTTP/1.1\r\nHost: localhost\r\n\r\n".toUTF8)
    waitUntil "REST dropped a stalled response without reporting it" observeTimeoutMs
      (hasFailureStage server .responseSend)
    let failures ← Rest.connectionFailures server
    unless failures.any (fun f => f.stage == .responseSend && f.message.contains "writer was stopped") do
      throw (IO.userError s!"unexpected REST response failure: {repr failures}")
  finally
    Async.block session.close
    awaitServerWait server "REST server did not retire the stalled response"

/-- Socket FIN proves the first waiter has started forced retirement, while
the handler is deliberately unable to return until we release it. -/
private def testConcurrentWait (config : Rest.Config) : IO Unit := do
  let started ← IO.mkRef false
  let release ← IO.Promise.new
  let server ← Rest.serve (fun _ => do
    started.set true
    discard <| IO.wait release.result?
    pure { json := "{}" }) config loopbackEphemeral
  let session ← establishHttp1 (← connectRaw server) (← freshClientConfig)
  try
    session.send "GET /owned HTTP/1.1\r\nHost: localhost\r\n\r\n".toUTF8
    waitUntil "handler did not start" observeTimeoutMs started.get
    -- A graceful waiter may begin first. It initiates shutdown but must
    -- leave the retirement claim available to callers with a shorter budget.
    let second ← (Rest.waitAsync server none).toIO
    unless ← server.shutdownToken.isCancelled do
      throw (IO.userError "REST async wait did not initiate shutdown")
    let forced ← (Rest.waitAsync server (some 0)).toIO
    let concurrent ← (Rest.waitAsync server (some 0)).toIO
    -- Starting an Async task does not imply that its selector registration
    -- has already run. Observe the subscription before checking the result.
    waitUntil "competing waiter did not subscribe outside the retirement lock" observeTimeoutMs do
      let some claim ← server.retirement.atomically get | return false
      return (← claim.registeredWaiters) > 0
    let some claim ← server.retirement.atomically get
      | throw (IO.userError "missing concurrent retirement claim")
    expectPeerClosed session.socket "first waiter did not force the socket closed"
    unless (← Rest.activeConnectionCount server) == 1 do
      throw (IO.userError "forced retirement hid an active handler")
    waitUntil "forced waiter did not finish" observeTimeoutMs (IO.hasFinished forced)
    let .error err := forced.get | throw (IO.userError "forced wait reported false success")
    unless (toString err).contains "could not join" do throw err
    waitUntil "competing force waiter did not finish" observeTimeoutMs (IO.hasFinished concurrent)
    let .error other := concurrent.get | throw (IO.userError "competing wait reported false success")
    unless toString err == toString other && (← claim.registeredWaiters) == 0 do
      throw (IO.userError "competing wait lost retirement result or left a waiter")
    if ← IO.hasFinished second then
      throw (IO.userError "second waiter returned while handler was still alive")
    release.resolve ()
    unless (← awaitTaskWithin second observeTimeoutMs).isSome do
      throw (IO.userError "second waiter did not join released handler")
    unless (← Rest.activeConnectionCount server) == 0 do
      throw (IO.userError "second waiter retained the released owner")
  finally
    release.resolve ()
    try Async.block session.close catch _ => pure ()
    awaitServerWait server "could not drain concurrent wait test"

/-- Model the accept loop pausing between its last token check and publishing
a connection. Missing that fence must report failure even with an empty
snapshot. A later wait still has to join the newly published exact task. -/
private def testLatePublication (config : Rest.Config) : IO Unit := do
  let original ← Rest.serve handler config loopbackEphemeral
  Rest.shutdown original
  (Async.ofAsyncTask original.acceptTask.task).block
  let publish ← IO.Promise.new
  let release ← IO.Promise.new
  let accepted ← Std.Async.TCP.Socket.Client.mk
  let late ← Async.toIO do
    discard <| Async.ofTask publish.result?
    let task ← Async.toIO do discard <| Async.ofTask release.result?
    let owner := Rest.ConnectionTask.mk (← Grpc.Internal.RetainedTask.new task)
      17 accepted (← IO.mkRef false)
    original.connectionTasks.atomically (m := IO) do modify fun owners => owners.push owner
  let server := { original with acceptTask := ← Grpc.Internal.RetainedTask.new late }
  try
    let early ← (Rest.waitAsync server (some 0)).toIO
    waitUntil "accept fence wait was unbounded" observeTimeoutMs (IO.hasFinished early)
    let .error err := early.get | throw (IO.userError "missed accept fence reported success")
    unless (toString err).contains "could not join" do throw err
    unless (← server.acceptTask.registeredWaiters) == 0 do
      throw (IO.userError "accept timeout retained a waiter")
    let retry ← (Rest.waitAsync server none).toIO
    publish.resolve ()
    waitUntil "late connection not published" observeTimeoutMs do
      return (← Rest.activeConnectionCount server) == 1
    if ← IO.hasFinished retry then
      throw (IO.userError "wait ignored late publication")
    release.resolve ()
    unless (← awaitTaskWithin retry observeTimeoutMs).isSome &&
        (← Rest.activeConnectionCount server) == 0 do
      throw (IO.userError "could not join late connection")
  finally
    publish.resolve ()
    release.resolve ()
    awaitServerWait server "late publication fixture did not drain"

/-- Forced shutdown joins exact owners and releases all accepted clients. -/
def testForcedWaitClearsOwnership (config : Rest.Config) : IO Unit := do
  let started ← IO.mkRef false
  let blockedHandler : Rest.Handler := fun _ => do
    started.set true
    -- Longer than the zero graceful-drain deadline but shorter than the bounded
    -- forced-owner join, so this exercises forced retirement without manufacturing
    -- an uncooperative user task that cannot be killed by Lean's cooperative
    -- `IO.cancel`.
    IO.sleep 50
    pure { json := "{\"released\":true}" }
  let server ← Rest.serve blockedHandler config loopbackEphemeral
  let socket ← connectRaw server
  let clientConfig ← freshClientConfig
  let session ← establishHttp1 socket clientConfig
  session.send "GET /forced HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".toUTF8
  waitUntil "REST forced-ownership test handler did not start" observeTimeoutMs started.get
  let waitTask ← IO.asTask (Rest.wait server (drainTimeoutMs := some 0))
  match ← awaitTaskWithin waitTask observeTimeoutMs with
  | none =>
      IO.cancel waitTask
      throw (IO.userError "REST forced wait exceeded its bounded owner join")
  | some () => pure ()
  unless (← Rest.activeConnectionCount server) == 0 do
    throw (IO.userError "REST forced wait retained accepted connection owners")
  expectPeerClosed session.socket "REST forced wait did not retire the accepted socket"
  try Async.block session.close catch _ => pure ()

def testRequests (config : Rest.Config) : IO Unit := do
  let server ← Rest.serve handler config loopbackEphemeral
  let port := serverPort server

  clientWork port

  Rest.shutdown server
  awaitServerWait server "REST server did not join completed request tasks"

public def main : IO Unit := do
  let certDer ← IO.FS.readBinFile "Test/Fixtures/Tls/server_cert.der"
  let signingKey ← IO.FS.readBinFile "Test/Fixtures/Tls/server_key.raw"
  let config : Rest.Config := {
    certificateChain := #[certDer],
    signingKey := signingKey
  }

  testRequests config
  testRequestHead
  testRequestFraming config
  testHttp1Handoff config
  testControlWriteFailure config
  testSilentHandshakeTimeout config
  testShutdownCancelsSilentHandshake config
  testShutdownCancelsIncompleteRequest config
  testRejectsTruncatedBodyAtPeerEof config true
  testRejectsTruncatedBodyAtPeerEof config false
  testWaitJoinsRunningHandler config
  testHandlerFailureObservable config
  testLateWriterFailureObservable config
  testStalledResponseObservable config
  testConcurrentWait config
  testLatePublication config
  testForcedWaitClearsOwnership config
  IO.println "all REST/TLS assertions passed"
