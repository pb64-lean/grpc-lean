import Std.Async.TCP

import Grpc

open Grpc
open Std.Async

def echoMethod : MethodName := { service := "grpc.tls.test.EchoService", method := "Echo" }
def failMethod : MethodName := { service := "grpc.tls.test.EchoService", method := "Fail" }

def registry : Except DuplicateMethod Registry := do
  let registry ← Registry.empty.registerUnary echoMethod (fun request => do
        let expected := (request.metadata.get? "expected-scheme").getD "https"
        unless request.metadata.get? ":scheme" == some expected do
          throw (Status.invalidArgument s!"wrong TLS :scheme, expected {expected}")
        pure { metadata := _root_.Http2.Headers.empty.insert "served-over" "tls", data := request.data, status := Status.ok })
  registry.registerUnary failMethod (fun _ => do
        throw (Status.invalidArgument "denied over TLS"))

def repeatByte (count : Nat) (value : UInt8) : ByteArray :=
  ByteArray.mk (Array.replicate count value)

/-- The client side of the loopback: connect over TLS (validating the self-signed
cert against the PEM trust anchor and the SNI hostname), then exercise several
RPCs. Runs as its own task so the main thread does not block the co-located
server during the client's handshake. -/
def clientWork (port : UInt16) (certPem : String) : IO Unit := do
  -- Hostname verification fails inside the handshake. The next connection
  -- must still work.
  let hostnameRejected ← try
      let unexpected ← Client.connectTls
        { address := Http2.Server.loopback port }
        {
          serverName := some "not-localhost.invalid"
          trustAnchorsPEM := some certPem
        }
      Async.block (Client.close unexpected)
      pure false
    catch _ =>
      pure true
  unless hostnameRejected do
    throw (IO.userError "TLS client unexpectedly accepted the wrong hostname")

  let client ← Client.connectTls
    { address := Http2.Server.loopback port }
    { serverName := some "localhost", trustAnchorsPEM := some certPem }

  let payload := "hello gRPC over TLS 1.3".toUTF8
  match ← Async.block (Client.call client "/grpc.tls.test.EchoService/Echo" payload) with
  | .error status => throw (IO.userError s!"TLS echo failed: {status.messageD}")
  | .ok (_, response) =>
      if response != payload then throw (IO.userError "TLS echo payload mismatch")
  IO.println "gRPC-over-TLS unary echo ok"

  match ← Async.block (Client.call client "/grpc.tls.test.EchoService/Fail" payload) with
  | .ok _ => throw (IO.userError "expected an error status over TLS")
  | .error status =>
      if status.code != Code.invalidArgument then
        throw (IO.userError "TLS error status code mismatch")
  IO.println "gRPC-over-TLS error propagation ok"

  match ← Async.block (Client.call client "/grpc.tls.test.EchoService/Echo" "again".toUTF8) with
  | .error status => throw (IO.userError s!"TLS second echo failed: {status.messageD}")
  | .ok (_, response) =>
      if response != "again".toUTF8 then throw (IO.userError "TLS second echo mismatch")
  IO.println "gRPC-over-TLS connection reuse ok"

  let big := repeatByte 120000 0x5a
  match ← Async.block (Client.call client "/grpc.tls.test.EchoService/Echo" big) with
  | .error status => throw (IO.userError s!"TLS large echo failed: {status.messageD}")
  | .ok (_, response) =>
      if response != big then throw (IO.userError "TLS large echo mismatch")
  IO.println "gRPC-over-TLS large message ok"

  Async.block (Client.close client)

  let overridden ← Client.connectTls
    { address := Http2.Server.loopback port, scheme := some "http" }
    { serverName := some "localhost", trustAnchorsPEM := some certPem }
  try
    let .ok (_, echoed) ← Async.block (Client.call overridden echoMethod.path payload
      { metadata := _root_.Http2.Headers.empty.insert "expected-scheme" "http" })
      | throw (IO.userError "TLS client ignored explicit scheme override")
    unless echoed == payload do throw (IO.userError "TLS override echo mismatch")
  finally
    Async.block (Client.close overridden)

  -- Development-only insecure transport requires an explicit policy opt-in.
  let insecureClient ← Client.connectTls
    { address := Http2.Server.loopback port }
    { insecureSkipVerification := true }
  match ← Async.block
      (Client.call insecureClient "/grpc.tls.test.EchoService/Echo" payload) with
  | .error status => throw (IO.userError s!"insecure TLS echo failed: {status.messageD}")
  | .ok (_, response) =>
      if response != payload then throw (IO.userError "insecure TLS echo payload mismatch")
  Async.block (Client.close insecureClient)
  IO.println "explicit insecure TLS policy opt-in ok"

/-- Request a client certificate while omitting ALPN. Inspect every record in
the reply, since a fatal alert alone cannot rule out an earlier Certificate. -/
private partial def inspectAlpnRejection (socket : TCP.Socket.Client)
    (config : _root_.Tls.Server.Config) : Async Unit := do
  let mut state := _root_.Tls.Server.start config
  while state.phase != .waitingClientFinished do
    let some bytes ← socket.recv? 4096 | throw (IO.userError "missing ClientHello")
    let output ← IO.ofExcept (_root_.Tls.Server.feed state bytes)
    unless output.wireBytes.isEmpty do socket.send output.wireBytes
    state := output.state
  let (hello, flight) ← IO.ofExcept (_root_.Tls.Handshake.decodeOne state.transcript)
  let offer ← IO.ofExcept (_root_.Tls.Handshake.parseClientHello hello)
  unless offer.alpnProtocols == #["h2"] do
    throw (IO.userError "gRPC offered a fallback protocol during mTLS")
  let mut remaining := flight
  let mut requested := false
  while !remaining.isEmpty do
    let (message, rest) ← IO.ofExcept (_root_.Tls.Handshake.decodeOne remaining)
    if message.msgType == _root_.Tls.Handshake.certificateRequestType then requested := true
    remaining := rest
  unless requested && state.alpnSelected.isNone do
    throw (IO.userError "expected CertificateRequest without ALPN")
  let some keys := state.readKeys? | throw (IO.userError "missing client handshake keys")
  let mut wire := state.decoder.buffered
  repeat
    let some bytes ← socket.recv? 13 | break
    wire := wire ++ bytes
  let (rest, records) ← IO.ofExcept (_root_.Tls.Record.decodeBuffered wire #[])
  let protectedRecords := records.filter fun record =>
    !(record.contentType == .changeCipherSpec && record.fragment == ⟨#[1]⟩)
  unless rest.isEmpty && protectedRecords.size == 1 do
    throw (IO.userError "expected only one encrypted alert before ALPN negotiation")
  let (_, alert) ← IO.ofExcept (_root_.Tls.Record.«open» keys protectedRecords[0]!)
  unless alert.contentType == .alert && alert.fragment == ⟨#[2, 120]⟩ do
    throw (IO.userError "expected fatal no_application_protocol before any client credentials")

private def testMissingAlpn (identity : _root_.Tls.Identity)
    (policy : _root_.Tls.Server.ClientAuthPolicy) (tls : _root_.Http2.Client.TlsConfig) : IO Unit := do
  let config : _root_.Tls.Server.Config := {
    serverRandom := ← HaclStar.Random.bytes 32
    x25519Private := ← HaclStar.Random.sampleX25519Private
    certificateChain := identity.certificateChain
    signingKey := identity.signingKey
    clientAuth := some policy
    alpnProtocols := []
  }
  let listener ← TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 1
  let task ← Async.toIO do
    let socket ← listener.accept
    try inspectAlpnRejection socket config
    finally try socket.shutdown catch _ => pure ()
  let rejection ← try
      let unexpected ← Client.connectTls { address := ← listener.getSockName } tls
      Async.block (Client.close unexpected)
      pure "client accepted a peer without ALPN"
    catch err => pure (toString err)
  -- A local configuration error would leave the peer waiting on accept.
  unless rejection.contains (toString _root_.Tls.Client.Error.noApplicationProtocol) do
    throw (IO.userError s!"unexpected ALPN result: {rejection}")
  Async.block (Async.ofAsyncTask task)

/-- Omit the ALPN extension entirely. The only server record must be a
plaintext fatal alert, with no ServerHello or encrypted CertificateRequest. -/
private def testMissingClientAlpn (server : Grpc.Server.Instance) : Async Unit := do
  let hello ← IO.ofExcept (_root_.Tls.Client.start {
    clientRandom := ← HaclStar.Random.bytes 32
    x25519Private := ← HaclStar.Random.sampleX25519Private
    legacySessionId := ← HaclStar.Random.bytes 32
    serverName := some "localhost"
    alpnProtocols := #[]
  })
  let socket ← TCP.Socket.Client.mk
  socket.connect server.localAddress
  try
    socket.send hello.wireBytes
    let mut wire := ByteArray.empty
    repeat
      let some bytes ← socket.recv? 4096 | break
      wire := wire ++ bytes
      if wire.size > 7 then throw (IO.userError "server sent a handshake flight without ALPN")
    let (rest, records) ← IO.ofExcept (_root_.Tls.Record.decodeBuffered wire #[])
    unless rest.isEmpty && records.size == 1 && records[0]!.contentType == .alert &&
        records[0]!.fragment == ⟨#[2, 120]⟩ do
      throw (IO.userError "missing fatal no_application_protocol before CertificateRequest")
  finally
    try socket.shutdown catch _ => pure ()

private def testMutualTls : IO Unit := do
  -- Public loopback fixtures from http2-lean's TlsHandshakeTest, valid 2020–2120.
  -- The server uses P-256 scalar 1 and the client uses Ed25519 seed 07…07.
  let serverPem ← IO.FS.readFile "Test/Fixtures/Tls/server_p256_cert.pem"
  let clientPem ← IO.FS.readFile "Test/Fixtures/Tls/client_ed25519_cert.pem"
  let now := (← Std.Time.Timestamp.now).toSecondsSinceUnixEpoch.toInt
  let serverChain ← IO.ofExcept (TLS13.X509.PEM.decodeCertificates serverPem)
  let clientChain ← IO.ofExcept (TLS13.X509.PEM.decodeCertificates clientPem)
  let identity ← IO.ofExcept (_root_.Tls.Identity.createWithKey serverChain
    (.p256 ((repeatByte 31 0).push 1)) .serverAuth now)
  let clientId ← IO.ofExcept (_root_.Tls.Identity.create clientChain (repeatByte 32 7) .clientAuth now)
  let policy : _root_.Tls.Server.ClientAuthPolicy := {
    trustStore := ← IO.ofExcept (TLS13.X509.Chain.TrustStore.decodePEM clientPem)
    now
  }
  let tls : _root_.Http2.Client.TlsConfig := {
    serverName := some "localhost"
    trustAnchorsPEM := some serverPem
    identity := some clientId
    alpnProtocols := #["http/1.1", "h2"]
    requireAlpn := false
    cipherSuites := #[.aes256GcmSha384]
  }
  let wrongOffer ← try
      let unexpected ← Client.connectTls { address := Grpc.Server.loopback 1 }
        { tls with alpnProtocols := #["http/1.1"] }
      Async.block (Client.close unexpected)
      pure "accepted HTTP/1.1"
    catch err => pure (toString err)
  unless wrongOffer.contains "h2 ALPN" do
    throw (IO.userError s!"expected local rejection of incompatible ALPN: {wrongOffer}")
  testMissingAlpn identity policy tls
  let server ← Grpc.Server.serveTls (← IO.ofExcept registry) {
    identity? := some identity
    -- This time predates the client certificate. Each handshake must refresh it.
    clientAuth? := some { policy with now := 0 }
    alpnProtocols := ["http/1.1", "h2"]
  } { address := Grpc.Server.loopback 0 }
  try
    Async.block (testMissingClientAlpn server)
    let config : Client.Config := { address := server.localAddress }
    -- A generic TLS client keeps its ALPN list, so the listener itself must
    -- reject HTTP/1.1 before it can ask for a client certificate.
    let wrongProtocol ← try
        let unexpected ← _root_.Http2.Client.bootstrapTls { address := server.localAddress }
          { tls with alpnProtocols := #["http/1.1"] }
        Async.block unexpected.close
        pure "negotiated HTTP/1.1"
      catch err => pure (toString err)
    unless wrongProtocol.contains (toString (_root_.Tls.Client.Error.peerAlert 2 120)) do
      throw (IO.userError s!"expected no_application_protocol from gRPC server: {wrongProtocol}")
    let client ← Client.connectTls config { tls with alpnProtocols := #[] }
    try
      let some session := client.tls | throw (IO.userError "missing TLS session")
      unless (← session.verifiedPeerChain?).isSome && (← session.alpnSelected) == some "h2" do
        throw (IO.userError "expected verified server chain and negotiated h2")
      match ← Async.block (Client.call client "/grpc.tls.test.EchoService/Echo" "mTLS".toUTF8) with
      | .error status => throw (IO.userError s!"mTLS echo failed: {status.messageD}")
      | .ok (_, data) =>
          unless data == "mTLS".toUTF8 do throw (IO.userError "mTLS echo mismatch")
    finally
      Async.block (Client.close client)
    -- The local handshake can return before the server checks client Finished.
    -- Wait for the RPC result and verify the rejection at the server too.
    let accepted ← try
        let anonymous ← Client.connectTls config { tls with identity := none }
        try
          let result ← Async.block (Client.call anonymous "/grpc.tls.test.EchoService/Echo" .empty)
          pure result.isOk
        finally
          Async.block (Client.close anonymous)
      catch _ => pure false
    if accepted then throw (IO.userError "required mTLS accepted an anonymous gRPC call")
  finally
    Grpc.Server.shutdown server
    Grpc.Server.wait server
  let required := toString _root_.Tls.Server.Error.clientCertificateRequired
  unless (← Grpc.Server.closedConnections server).any (·.cause.describe.contains required) do
    throw (IO.userError "server did not require a client certificate")
  IO.println "P-256 gRPC mTLS and pre-disclosure h2 negotiation ok"

def main : IO Unit := do
  -- Local policy validation precedes socket creation/connection.
  let missingTrustError? ← try
      let unexpected ← Client.connectTls
        { address := Http2.Server.loopback 1 }
        { serverName := some "localhost" }
      Async.block (Client.close unexpected)
      pure none
    catch error =>
      pure (some error)
  match missingTrustError? with
  | some (.userError message) =>
      unless message.contains "TLS trust anchors are required" do
        throw (IO.userError s!"unexpected missing-trust error: {message}")
  | some error =>
      throw (IO.userError s!"unexpected missing-trust error: {error}")
  | none =>
      throw (IO.userError "TLS connection without trust anchors unexpectedly succeeded")

  let missingNameError? ← try
      let unexpected ← Client.connectTls
        { address := Http2.Server.loopback 1 }
        { trustAnchorsPEM := some "not reached" }
      Async.block (Client.close unexpected)
      pure none
    catch error =>
      pure (some error)
  match missingNameError? with
  | some (.userError message) =>
      unless message.contains "TLS hostname verification requires" do
        throw (IO.userError s!"unexpected missing-name error: {message}")
  | some error =>
      throw (IO.userError s!"unexpected missing-name error: {error}")
  | none =>
      throw (IO.userError "TLS connection without a verification name unexpectedly succeeded")

  let invalidTrustError? ← try
      let unexpected ← Client.connectTls
        { address := Http2.Server.loopback 1 }
        {
          serverName := some "localhost"
          trustAnchorsPEM := some "not a PEM certificate"
        }
      Async.block (Client.close unexpected)
      pure none
    catch error =>
      pure (some error)
  match invalidTrustError? with
  | some (.userError message) =>
      unless message.startsWith "TLS trust anchors:" do
        throw (IO.userError s!"unexpected invalid-trust error: {message}")
  | some error =>
      throw (IO.userError s!"unexpected invalid-trust error: {error}")
  | none =>
      throw (IO.userError "invalid TLS trust anchors unexpectedly succeeded")

  let certDer ← IO.FS.readBinFile "Test/Fixtures/Tls/server_cert.der"
  let signingKey ← IO.FS.readBinFile "Test/Fixtures/Tls/server_key.raw"
  let certPem ← IO.FS.readFile "Test/Fixtures/Tls/server_cert.pem"

  let server ← Grpc.Server.serveTls (← IO.ofExcept registry)
    { certificateChain := #[certDer], signingKey := signingKey }
    { address := Http2.Server.loopback 0 }
  let port := match server.localAddress with
    | .v4 addr => addr.port
    | .v6 addr => addr.port

  try
    let clientTask ← IO.asTask (clientWork port certPem)
    match ← IO.wait clientTask with
    | .ok () => pure ()
    | .error e => throw e
  finally
    Grpc.Server.shutdown server
    Grpc.Server.wait server
  testMutualTls
  IO.println "all gRPC/TLS assertions passed"
