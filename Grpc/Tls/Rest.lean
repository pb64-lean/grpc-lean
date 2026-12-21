module

public import Std.Async.TCP
public import Std.Async.Timer
public import Std.Sync.CancellationToken
public import Http2.Tls.Session
public import Grpc.Internal.Async
import Grpc.Tls.ServerConfig

public section

namespace Grpc
namespace Tls
namespace Rest

/-!
A minimal HTTP/1.1 JSON server over TLS 1.3. Terminates TLS (ALPN "http/1.1")
and dispatches each request to a handler returning a JSON body. Intended for
plain REST endpoints; it shares the `ServerSession` record layer with the gRPC
path, so the same certificate/key drives both.

Scope: one request per connection (`Connection: close` semantics), request line
+ headers + optional `Content-Length` body. Enough for JSON REST endpoints; not
a general HTTP server (that is `Std.Http`).
-/

open _root_.Tls
open Std
open Std.Net
open Std.Async
open Grpc.Internal (OneShot RetainedTask deadlineAfterMs gatedTask)

/-- A parsed HTTP request. -/
structure Request where
  method : String
  path : String
  headers : Array (String × String) := #[]
  body : ByteArray := ByteArray.empty

/-- A handler response: a status code, reason, and JSON body string. -/
structure Response where
  status : Nat := 200
  reason : String := "OK"
  json : String

abbrev Handler := Request → IO Response

/-- The phase in which one REST connection encountered a connection-local
failure.  These failures do not stop the accept loop or make `wait` fail: a
hostile or abruptly disconnected peer is local to its connection.  They are
retained in a bounded log so failures after an asynchronous TLS enqueue are not
mistaken for successful delivery. -/
inductive ConnectionFailureStage where
  | handshake
  | request
  | handler
  | responseSend
  | recordWriter
  | connectionTask
  deriving Inhabited, Repr, BEq

/-- One observable connection-local failure. -/
structure ConnectionFailure where
  connectionId : Nat
  stage : ConnectionFailureStage
  message : String
  deriving Inhabited, Repr

private def findSubarray (haystack needle : ByteArray) (start limit : Nat) : Option Nat :=
  if needle.size == 0 || min haystack.size limit < needle.size then none
  else Id.run do
    for i in [start:min haystack.size limit - needle.size + 1] do
      let mut hit := true
      for j in [0:needle.size] do
        if haystack.get! (i + j) != needle.get! j then
          hit := false
          break
      if hit then
        return some i
    return none

/-- Maximum request line and headers, including the terminating CRLF pair. -/
def maxRequestHeadBytes : Nat := 16 * 1024

/-- Maximum accepted Content-Length for a REST request (4 MiB). -/
def maxRequestBodyBytes : Nat := 4 * 1024 * 1024

private inductive HeadError where
  | badRequest (message : String)
  | headTooLarge
  | payloadTooLarge
  | unsupportedTransferEncoding

/-- RFC 9112 §5.1 allows optional SP/HTAB around the value. Whitespace
before the colon, folded lines and bare line breaks are invalid. -/
private def parseHeader (line : String) : Except HeadError (String × String) := do
  let key := (line.takeWhile (· != ':')).copy
  let tokenChar := fun (c : Char) => c.isAlphanum || "!#$%&'*+-.^_`|~".contains c
  if key.isEmpty || key == line || !key.all tokenChar then
    throw (.badRequest "malformed request header")
  let value := line.drop (key.length + 1)
  unless value.all (fun c => c == '\t' || (c >= ' ' && c.toNat != 127)) do
    throw (.badRequest "invalid request header value")
  return (key, value.trimAscii.copy)

/-- RFC 9112 §6.3. Repeated or combined lengths must agree on one decimal
octet count. This endpoint supports only fixed-length request bodies. -/
private def requestLength (headers : Array (String × String)) : Except HeadError Nat := do
  let mut length? : Option Nat := none
  let mut transferEncoding? : Option String := none
  for (key, value) in headers do
    match key.toLower with
    | "content-length" =>
      for item in value.splitOn "," do
        let digits := item.trimAscii
        if digits.isEmpty then throw (.badRequest "invalid Content-Length")
        -- Bound the accumulator even for arbitrarily long decimal fields.
        let mut n := 0
        for digit in digits do
          unless digit.isDigit do throw (.badRequest "invalid Content-Length")
          n := n * 10 + (digit.toNat - '0'.toNat)
          if n > maxRequestBodyBytes then throw .payloadTooLarge
        if length?.any (· != n) then throw (.badRequest "conflicting Content-Length values")
        length? := some n
    | "transfer-encoding" => transferEncoding? := some value
    | _ => pure ()
  if let some coding := transferEncoding? then
    if length?.isSome then throw (.badRequest "Transfer-Encoding with Content-Length")
    unless (coding.splitOn ",").getLast?.any (·.trimAscii.copy.toLower == "chunked") do
      throw (.badRequest "Transfer-Encoding without final chunked coding")
    throw .unsupportedTransferEncoding
  return length?.getD 0

/-- Parse the request head (request line + headers) from `bytes`, returning the
request (with empty body), the declared content length, and the byte offset just
past the blank line. `none` if the head is not yet complete. -/
private def parseHead (bytes : ByteArray) (start : Nat := 0) : Except HeadError (Option (Request × Nat × Nat)) := do
  let doubleCrlf := "\r\n\r\n".toUTF8
  match findSubarray bytes doubleCrlf start maxRequestHeadBytes with
  | none =>
      if bytes.size >= maxRequestHeadBytes then throw .headTooLarge
      pure none
  | some headEnd =>
      let headBytes := bytes.extract 0 headEnd
      let some headText := String.fromUTF8? headBytes
        | throw (.badRequest "request head is not valid UTF-8")
      let lines := headText.splitOn "\r\n"
      let some requestLine := lines[0]?
        | throw (.badRequest "empty request")
      if requestLine.contains '\r' || requestLine.contains '\n' then
        throw (.badRequest "malformed request line")
      let [method, path, version] := requestLine.splitOn " "
        | throw (.badRequest "malformed request line")
      if method.isEmpty || path.isEmpty || (version != "HTTP/1.1" && version != "HTTP/1.0") then
        throw (.badRequest "malformed request line")
      let headers := (← (lines.drop 1).mapM parseHeader).toArray
      let contentLength ← requestLength headers
      pure (some ({ method, path, headers }, contentLength, headEnd + doubleCrlf.size))

private def encodeResponse (response : Response) : ByteArray :=
  let bodyBytes := response.json.toUTF8
  let head := s!"HTTP/1.1 {response.status} {response.reason}\r\n\
    Content-Type: application/json\r\n\
    Content-Length: {bodyBytes.size}\r\n\
    Connection: close\r\n\r\n"
  head.toUTF8.append bodyBytes

/-- Read one complete request and return the write acknowledgement for its
response. Retirement owns the bounded wait for that acknowledgement. -/
private partial def serveOneRequest (session : _root_.Http2.Tls.ServerSession) (handler : Handler)
    (readSize : UInt64)
    (shutdownToken : Std.CancellationToken)
    (reportFailure : ConnectionFailureStage → String → IO Unit)
    (buffered : ByteArray) (scanFrom : Nat := 0) : Async (Option (AsyncTask Unit)) := do
  match parseHead buffered scanFrom with
  | .error error =>
      let (message, response) : String × Response := match error with
        | .badRequest message =>
          (message, { status := 400, reason := "Bad Request", json := "{\"error\":\"bad request\"}" })
        | .headTooLarge =>
          (s!"request head exceeds {maxRequestHeadBytes} bytes", {
            status := 431, reason := "Request Header Fields Too Large",
            json := "{\"error\":\"request head too large\"}" })
        | .payloadTooLarge =>
          (s!"Content-Length exceeds {maxRequestBodyBytes} bytes", {
            status := 413, reason := "Payload Too Large", json := "{\"error\":\"payload too large\"}" })
        | .unsupportedTransferEncoding =>
          ("unsupported Transfer-Encoding", {
            status := 501, reason := "Not Implemented",
            json := "{\"error\":\"unsupported transfer encoding\"}" })
      reportFailure .request message
      return some (← Async.toIO (session.sendAcknowledged (encodeResponse response)))
  | .ok none =>
      -- recvApp watches the TLS writer as well as socket input and shutdown,
      -- including while waiting for more data after a reciprocal KeyUpdate.
      match ← session.recvApp readSize (stopToken := some shutdownToken) with
      | none =>
          unless ← shutdownToken.isCancelled do
            reportFailure .request "peer closed before completing the request head"
          return none
      | some more =>
          -- Only the last three bytes can start a split CRLF CRLF.
          let next := buffered.size - 3
          serveOneRequest session handler readSize shutdownToken reportFailure
            (buffered.append more) next
  | .ok (some (request, contentLength, bodyStart)) =>
      let mut body := buffered.extract bodyStart buffered.size
      -- Read until the declared body is complete.
      let mut open? := true
      while body.size < contentLength && open? do
        match ← session.recvApp readSize (stopToken := some shutdownToken) with
        | none => open? := false
        | some more => body := body.append more
      -- EOF before the declared body length is a truncated request, not a
      -- shorter valid body.  It must never reach the application handler.
      if body.size < contentLength then
        unless ← shutdownToken.isCancelled do
          reportFailure .request
            s!"peer closed after {body.size} of {contentLength} request-body bytes"
        return none
      -- A handler already running at shutdown may complete its one response.
      if ← shutdownToken.isCancelled then return none
      let request := { request with body := body.extract 0 contentLength }
      -- Also cover a complete request coalesced with the handshake, which
      -- bypasses recvApp, and a writer failure racing the last body read.
      if let some err ← session.writerFailure? then throw err
      let response ← try handler request
        catch err =>
          reportFailure .handler (toString err)
          pure { status := 500, reason := "Internal Server Error", json := "{\"error\":\"handler failed\"}" }
      -- Enqueue before close_notify. The first suspension waits for the writer.
      some <$> Async.toIO (session.sendAcknowledged (encodeResponse response))

/-- Static TLS identity and client authentication policy for the REST server. -/
structure Config where
  /-- DER certificates, leaf first, for the legacy Ed25519 identity. -/
  certificateChain : Array ByteArray := #[]
  /-- Ed25519 seed (32 bytes) matching the leaf certificate. -/
  signingKey : ByteArray := .empty
  readSize : UInt64 := 16384
  noDelay : Bool := true
  /-- A validated server identity overrides both legacy fields. -/
  identity? : Option _root_.Tls.Identity := none
  /-- Verify client certificates using the current time at each handshake. -/
  clientAuth? : Option _root_.Tls.Server.ClientAuthPolicy := none
  /-- Total time allowed for one TLS handshake, including the wait for ClientHello. -/
  handshakeTimeoutMs : Nat := 10000

private structure ConnectionTask extends RetainedTask (Except IO.Error Unit) where
  id : Nat
  client : TCP.Socket.Client
  /-- A retry joins the original task without sending a second shutdown. -/
  forced : IO.Ref Bool

private abbrev Retirement := OneShot (Except IO.Error Unit)

/-- A running REST-over-TLS server.  The private task handles are exact owners:
`wait` can observe the accept loop and every accepted connection rather than
leaving either kind of task detached. -/
structure Server where
  socket : TCP.Socket.Server
  localAddress : SocketAddress
  shutdownToken : Std.CancellationToken
  private acceptTask : RetainedTask (Except IO.Error Unit)
  private acceptForced : IO.Ref Bool
  private connectionTasks : Std.Mutex (Array ConnectionTask)
  private retirement : Std.Mutex (Option Retirement)
  private failureLog : Std.Mutex (Array ConnectionFailure)

/-- Keep observability bounded for a long-lived endpoint under hostile traffic. -/
private def maxConnectionFailures : Nat := 64

private def recordConnectionFailure (failures : Std.Mutex (Array ConnectionFailure))
    (failure : ConnectionFailure) : IO Unit := do
  failures.atomically do
    let failures := (← get).push failure
    let excess := failures.size - maxConnectionFailures
    set (failures.extract excess failures.size)

/-- The last (at most) 64 connection-local failures, oldest first.  These are
diagnostic records rather than server-fatal errors: malformed peers, handler
exceptions, and transport failures remain scoped to their accepted connection. -/
def connectionFailures (server : Server) : IO (Array ConnectionFailure) :=
  server.failureLog.atomically get

/-- Number of accepted connection owners currently retained by the server.
After `wait` returns successfully this is zero, including after forced timeout
retirement. -/
def activeConnectionCount (server : Server) : IO Nat := do
  pure (← server.connectionTasks.atomically get).size

/-- Bound the write-side shutdown.  The current `Std.Async.TCP` API has no
full socket close, so a peer that stops reading can otherwise leave
`uv_shutdown` pending indefinitely. -/
private def closeFlushTimeoutMs : Nat := 200

private def shutdownSocket (client : TCP.Socket.Client) : Async Unit := do
  try
    Grpc.Internal.retireTaskWithin (← Async.toIO client.shutdown) closeFlushTimeoutMs
  catch _ =>
    pure ()

/-- Finish a one-request REST session in wire order: application response,
TLS `close_notify`, bounded writer drain, then transport half-close. The normal
path delivers the coalesced response/alert before EOF; a non-reading peer cannot
hold teardown open indefinitely. -/
private def retireSession (session : _root_.Http2.Tls.ServerSession)
    (responseAck? : Option (AsyncTask Unit))
    (reportFailure : ConnectionFailureStage → String → IO Unit) : Async Unit := do
  try
    session.close
  catch err =>
    session.abort
    reportFailure .recordWriter (toString err)
  -- The bounded drain resolves pending acknowledgements even on timeout,
  -- which can stop the writer without setting a socket error.
  let writerFailure? ← session.writerFailure?
  if let some ack := responseAck? then
    try Async.ofAsyncTask ack
    catch err =>
      if writerFailure?.isNone then reportFailure .responseSend (toString err)
  if let some err := writerFailure? then reportFailure .recordWriter (toString err)

private def serveRestConnection (connectionId : Nat) (handler : Handler) (config : Config)
    (shutdownToken : Std.CancellationToken)
    (failures : Std.Mutex (Array ConnectionFailure))
    (client : TCP.Socket.Client) : Async Unit := do
  let reportFailure (stage : ConnectionFailureStage) (message : String) : IO Unit :=
    recordConnectionFailure failures { connectionId, stage, message }
  let established : Except IO.Error (_root_.Http2.Tls.ServerSession × ByteArray) ← try
      if config.noDelay then
        client.noDelay
      let makeConfig := ServerConfig.fresh "http/1.1" config.certificateChain config.signingKey
        config.identity? config.clientAuth?
      Except.ok <$> ServerConfig.establish client makeConfig config.readSize
        config.handshakeTimeoutMs shutdownToken
    catch err =>
      pure (Except.error err)
  match established with
  | Except.error err =>
      -- Cancellation during server shutdown is expected; a peer or handshake
      -- failure while serving remains observable and connection-local.
      unless ← shutdownToken.isCancelled do
        reportFailure .handshake (toString err)
      shutdownSocket client
  | Except.ok (session, handshakeLeftover) =>
      -- Cleanup is deliberately outside request processing so every exit after
      -- a successful handshake closes the record queue and retires the socket.
      -- A fast client's request head can ride in the same transport chunk as its
      -- TLS Finished; those decrypted bytes seed the request buffer.
      let responseAck? ← try
          serveOneRequest session handler config.readSize shutdownToken reportFailure handshakeLeftover
        catch err =>
          -- Retirement reports a failed control write as a record-writer
          -- failure, even when it woke the reader before a request arrived.
          unless (← shutdownToken.isCancelled) || (← session.writerFailure?).isSome do
            reportFailure .request (toString err)
          pure none
      retireSession session responseAck? reportFailure

private inductive AcceptEvent where
  | accepted (client : TCP.Socket.Client)
  | shutdown

/-- Detach only completed owners. A late accept may be pruning at the same
time as a forced retirement. Only the caller taking the owner records its
result. All joins, error reporting and cancellation happen after unlock. -/
private def pruneFinishedConnectionTasks (tasks : Std.Mutex (Array ConnectionTask))
    (failures : Std.Mutex (Array ConnectionFailure)) : IO Unit := do
  let finished ← tasks.atomically do
    let mut live := #[]
    let mut finished := #[]
    for owner in ← get do
      if ← IO.hasFinished owner.task then
        finished := finished.push owner
      else
        live := live.push owner
    unless finished.isEmpty do set live
    return finished
  for owner in finished do
    if let .error err := owner.task.get then
      unless ← owner.forced.get do
        recordConnectionFailure failures {
          connectionId := owner.id
          stage := .connectionTask
          message := toString err
        }

private def spawnRestConnection (handler : Handler) (config : Config)
    (shutdownToken : Std.CancellationToken) (tasks : Std.Mutex (Array ConnectionTask))
    (failures : Std.Mutex (Array ConnectionFailure))
    (nextConnectionId : IO.Ref Nat) (client : TCP.Socket.Client) : IO Unit := do
  let id ← nextConnectionId.modifyGet fun id => (id, id + 1)
  let (gate, task) ← gatedTask (α := Unit) fun _ =>
    serveRestConnection id handler config shutdownToken failures client
  let owner := ConnectionTask.mk (← RetainedTask.new task) id client (← IO.mkRef false)
  tasks.atomically do modify fun owners => owners.push owner
  gate.resolve ()
  pruneFinishedConnectionTasks tasks failures

private partial def acceptLoop (socket : TCP.Socket.Server) (handler : Handler)
    (config : Config) (token : Std.CancellationToken)
    (tasks : Std.Mutex (Array ConnectionTask))
    (failures : Std.Mutex (Array ConnectionFailure))
    (nextConnectionId : IO.Ref Nat) : Async Unit := do
  if ← token.isCancelled then return
  let event ← Selectable.one #[
    Selectable.case socket.acceptSelector fun client => pure (AcceptEvent.accepted client),
    Selectable.case (Grpc.Internal.safeTokenSelector token) fun _ => pure AcceptEvent.shutdown
  ]
  match event with
  | AcceptEvent.shutdown => pure ()
  | AcceptEvent.accepted client =>
      -- Accept and shutdown can become ready together.  Do not publish a new
      -- connection after shutdown has won; retire the accepted socket instead.
      if ← token.isCancelled then
        shutdownSocket client
      else
        spawnRestConnection handler config token tasks failures nextConnectionId client
        acceptLoop socket handler config token tasks failures nextConnectionId

/-- Bind and serve a JSON REST API over TLS 1.3 (ALPN "http/1.1"). -/
def serve (handler : Handler) (config : Config)
    (address : SocketAddress := .v4 { addr := IPv4Addr.ofParts 127 0 0 1, port := 8443 }) :
    IO Server := do
  ServerConfig.validateIdentity config.certificateChain config.signingKey config.identity?
  let socket ← TCP.Socket.Server.mk
  socket.bind address
  socket.listen 1024
  if config.noDelay then
    socket.noDelay
  let localAddress ← socket.getSockName
  let token ← Std.CancellationToken.new
  let connectionTasks ← Std.Mutex.new (#[] : Array ConnectionTask)
  let retirement ← Std.Mutex.new (none : Option Retirement)
  let failureLog ← Std.Mutex.new (#[] : Array ConnectionFailure)
  let nextConnectionId ← IO.mkRef 0
  let acceptTask ← Async.toIO
    (acceptLoop socket handler config token connectionTasks failureLog nextConnectionId)
  pure {
    socket := socket,
    localAddress := localAddress,
    shutdownToken := token,
    acceptTask := ← RetainedTask.new acceptTask,
    acceptForced := ← IO.mkRef false,
    connectionTasks := connectionTasks,
    retirement := retirement,
    failureLog := failureLog
  }

def shutdown (server : Server) : IO Unit := do
  discard <| _root_.Http2.CancellationToken.cancel server.shutdownToken .shutdown

/-- Joining acceptance closes publication. Only then is a snapshot of
the registry sufficient to establish graceful drain. Every observation
shares the same monotonic deadline and leaves the owner in the registry. -/
private def waitOwnedUntil (server : Server) (deadline : Option MonoInstantNs) :
    Async Bool := do
  unless ← server.acceptTask.waitUntil deadline do return false
  for owner in ← server.connectionTasks.atomically get do
    unless ← owner.waitUntil deadline do return false
  return true

/-- A forced waiter gives a racing accept a bounded chance to finish
publication. If it misses the bound, retain all late owners for a retry.
Start every socket shutdown before suspending on any connection owner. -/
private def retireOwners (server : Server) : Async Unit := do
  unless ← IO.hasFinished server.acceptTask.task do
    if !(← server.acceptForced.swap true) then IO.cancel server.acceptTask.task
  let fenced ← server.acceptTask.waitUntil (← deadlineAfterMs (some closeFlushTimeoutMs))
  let owners ← server.connectionTasks.atomically get
  let mut shutdowns := #[]
  for owner in owners do
    unless ← IO.hasFinished owner.task do
      unless ← owner.forced.swap true do
        IO.cancel owner.task
        shutdowns := shutdowns.push (← Async.toIO (shutdownSocket owner.client))
  let deadline ← deadlineAfterMs (some closeFlushTimeoutMs)
  for owner in owners do
    unless ← owner.waitUntil deadline do break
  -- Each helper has its own bounded native operation. Join the helpers
  -- cooperatively even when the application owner exceeds its budget.
  for task in shutdowns do
    try Async.ofAsyncTask task catch _ => pure ()
  pruneFinishedConnectionTasks server.connectionTasks server.failureLog
  unless fenced && (← activeConnectionCount server) == 0 do
    throw (IO.userError
      "REST shutdown could not join every cancelled task within the retirement bound")
  unless ← server.acceptForced.get do
    if let .error err ← Async.ofTask server.acceptTask.task then throw err

/-- Claim only the cleanup attempt. A graceful waiter must never hold this
mutex while a finite waiter needs to force shutdown. A successful result is
sticky. After a timeout the exact owners stay available for a later attempt. -/
private def claimRetirement (server : Server) : BaseIO (Retirement × Bool) :=
  server.retirement.atomically do
    if let some running ← get then return (running, false)
    let done ← OneShot.new
    set (some done)
    return (done, true)

/-- REST wait initiates shutdown, including when called before shutdown.
Passing none allows an unbounded grace period. Concurrent finite waiters
share one bounded retirement and observe its result outside the mutex. -/
def waitAsync (server : Server) (drainTimeoutMs : Option Nat := some 30000) :
    Async Unit := do
  let grace ← deadlineAfterMs drainTimeoutMs
  shutdown server
  let drained ← waitOwnedUntil server grace
  repeat
    let (done, elected) ← claimRetirement server
    if elected then
      let result ← try
          retireOwners server
          pure (Except.ok ())
        catch err => pure (Except.error err)
      if let .error _ := result then
        server.retirement.atomically (m := IO) do set (none : Option Retirement)
      discard <| done.resolve result
    match ← done.wait with
    | .ok () => return
    | .error err =>
      -- A previous force attempt can time out just before our graceful
      -- join finishes. Reclaim cleanup for those now-finished owners.
      if elected || !drained then throw err

/-- Initiate shutdown and synchronously join the REST server. -/
def wait (server : Server) (drainTimeoutMs : Option Nat := some 30000) : IO Unit :=
  (waitAsync server drainTimeoutMs).block

end Rest
end Tls
end Grpc
