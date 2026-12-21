module

public import Std.Async.TCP
public import Std.Async.Timer
public import Std.Sync.CancellationToken
public import Http2.Tls.Session
import Grpc.Internal.Async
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

private structure ConnectionTask where
  id : Nat
  client : TCP.Socket.Client
  task : AsyncTask Unit

/-- A running REST-over-TLS server.  The private task handles are exact owners:
`wait` can observe the accept loop and every accepted connection rather than
leaving either kind of task detached. -/
structure Server where
  socket : TCP.Socket.Server
  localAddress : SocketAddress
  shutdownToken : Std.CancellationToken
  private acceptTask : AsyncTask Unit
  private connectionTasks : Std.Mutex (Array ConnectionTask)
  private retirement : Std.Mutex Unit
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
    Async.race
      client.shutdown
      (Std.Async.sleep (Std.Time.Millisecond.Offset.ofNat closeFlushTimeoutMs))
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

private def retainConnectionTask (tasks : Std.Mutex (Array ConnectionTask))
    (owner : ConnectionTask) : IO Unit :=
  tasks.atomically do modify fun owners => owners.push owner

/-- Reap completed owners during normal serving so a long-lived REST server's
ownership registry is proportional to live connections, not historical traffic. -/
private def pruneFinishedConnectionTasks (tasks : Std.Mutex (Array ConnectionTask))
    (failures : Std.Mutex (Array ConnectionFailure)) : IO Unit := do
  let owners ← tasks.atomically get
  let mut finishedIds : Array Nat := #[]
  for owner in owners do
    if ← IO.hasFinished owner.task then
      match owner.task.get with
      | .ok () => pure ()
      | .error err =>
          recordConnectionFailure failures {
            connectionId := owner.id
            stage := .connectionTask
            message := toString err
          }
      finishedIds := finishedIds.push owner.id
  unless finishedIds.isEmpty do
    tasks.atomically do
      modify fun owners => owners.filter fun owner => !(finishedIds.contains owner.id)

private def spawnRestConnection (handler : Handler) (config : Config)
    (shutdownToken : Std.CancellationToken) (tasks : Std.Mutex (Array ConnectionTask))
    (failures : Std.Mutex (Array ConnectionFailure))
    (nextConnectionId : IO.Ref Nat) (client : TCP.Socket.Client) : IO Unit := do
  let id ← nextConnectionId.get
  nextConnectionId.set (id + 1)
  let task ← Async.toIO
    (serveRestConnection id handler config shutdownToken failures client)
  retainConnectionTask tasks { id := id, client := client, task := task }
  pruneFinishedConnectionTasks tasks failures

private partial def acceptLoop (socket : TCP.Socket.Server) (handler : Handler)
    (config : Config) (token : Std.CancellationToken)
    (tasks : Std.Mutex (Array ConnectionTask))
    (failures : Std.Mutex (Array ConnectionFailure))
    (nextConnectionId : IO.Ref Nat) : Async Unit := do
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
  let retirement ← Std.Mutex.new ()
  let failureLog ← Std.Mutex.new (#[] : Array ConnectionFailure)
  let nextConnectionId ← IO.mkRef 0
  let acceptTask ← Async.toIO
    (acceptLoop socket handler config token connectionTasks failureLog nextConnectionId)
  pure {
    socket := socket,
    localAddress := localAddress,
    shutdownToken := token,
    acceptTask := acceptTask,
    connectionTasks := connectionTasks,
    retirement := retirement,
    failureLog := failureLog
  }

def shutdown (server : Server) : IO Unit := do
  discard <| _root_.Http2.CancellationToken.cancel server.shutdownToken .shutdown

private def ownedTasksFinished (server : Server) : IO Bool := do
  if !(← IO.hasFinished server.acceptTask) then
    return false
  let owners ← server.connectionTasks.atomically get
  for owner in owners do
    if !(← IO.hasFinished owner.task) then
      return false
  pure true

private partial def waitOwnedTasks (server : Server) (remainingMs : Option Nat) : IO Bool := do
  if ← ownedTasksFinished server then
    pure true
  else
    match remainingMs with
    | some 0 => pure false
    | _ =>
        IO.sleep 1
        waitOwnedTasks server (remainingMs.map (· - 1))

private def takeConnectionTasks (server : Server) : IO (Array ConnectionTask) := do
  server.connectionTasks.atomically do
    let owners ← get
    set (#[] : Array ConnectionTask)
    pure owners

private def joinConnectionOwner (server : Server) (owner : ConnectionTask)
    (recordTaskError : Bool := true) : IO Bool := do
  if !(← IO.hasFinished owner.task) then
    return false
  match owner.task.get with
  | .ok () => pure ()
  | .error err =>
      if recordTaskError then
        recordConnectionFailure server.failureLog {
          connectionId := owner.id
          stage := .connectionTask
          message := toString err
        }
  pure true

private def joinFinishedOwners (server : Server) : IO (Option IO.Error) := do
  -- `ownedTasksFinished` established these gets are non-blocking. Taking the
  -- registry transfers ownership locally and clears every retained client/task
  -- before this function returns.
  let acceptError? := match server.acceptTask.get with
    | .ok () => none
    | .error err => some err
  let owners ← takeConnectionTasks server
  for owner in owners do
    discard <| joinConnectionOwner server owner
  pure acceptError?

private def taskSetFinished (acceptTask : AsyncTask Unit)
    (owners : Array ConnectionTask) : IO Bool := do
  if !(← IO.hasFinished acceptTask) then
    return false
  for owner in owners do
    if !(← IO.hasFinished owner.task) then
      return false
  pure true

private def waitCancelledOwners (acceptTask : AsyncTask Unit)
    (owners : Array ConnectionTask) : IO Bool := do
  for _ in [0:closeFlushTimeoutMs + 1] do
    if ← taskSetFinished acceptTask owners then
      return true
    IO.sleep 1
  pure false

private def forceRetireOwners (server : Server) : IO (Option IO.Error) := do
  let acceptWasFinished ← IO.hasFinished server.acceptTask
  let preexistingAcceptError? := if acceptWasFinished then
      match server.acceptTask.get with
      | .ok () => none
      | .error err => some err
    else
      none
  IO.cancel server.acceptTask
  -- The sticky shutdown token prevents the accept loop from publishing after
  -- shutdown wins. Give an accept that was already between selection and its
  -- token re-check a bounded opportunity to close that publication fence.
  for _ in [0:closeFlushTimeoutMs + 1] do
    if ← IO.hasFinished server.acceptTask then break
    IO.sleep 1
  -- Only a joined accept owner closes publication. If it misses this bound we
  -- still retire the owners currently visible, but return an ownership error;
  -- any exceptionally late publication remains in the registry rather than
  -- being silently orphaned.
  let acceptFenceClosed ← IO.hasFinished server.acceptTask
  -- Leave all owners visible to concurrent observers until after joining.
  let owners ← server.connectionTasks.atomically get
  let mut joined : Std.HashSet Nat := {}
  let mut cancelledOwners : Array ConnectionTask := #[]
  let mut retireTasks : Array (AsyncTask Unit) := #[]
  for owner in owners do
    if ← IO.hasFinished owner.task then
      discard <| joinConnectionOwner server owner
      joined := joined.insert owner.id
    else
      IO.cancel owner.task
      cancelledOwners := cancelledOwners.push owner
      retireTasks := retireTasks.push (← Async.toIO (shutdownSocket owner.client))
  -- All bounded shutdowns start before the bounded exact-owner join. They are
  -- retained and joined below, so forced retirement creates no detached cleanup.
  discard <| waitCancelledOwners server.acceptTask cancelledOwners
  for task in retireTasks do
    discard <| IO.wait task
  for owner in cancelledOwners do
    -- An error caused by the deliberate force-path cancellation is not a
    -- connection failure. Genuine errors from owners already complete before
    -- cancellation were recorded in the loop above.
    if ← joinConnectionOwner server owner (recordTaskError := false) then
      joined := joined.insert owner.id
  -- Preserve both unfinished owners and any late accept-loop publication.
  server.connectionTasks.atomically do
    modify fun retained => retained.filter fun owner => !joined.contains owner.id
  if !acceptFenceClosed || joined.size != owners.size then
    pure (some (IO.userError
      "REST shutdown could not join every cancelled task within the retirement bound"))
  else
    -- Like cancelled connection owners, an error produced only after our
    -- deliberate accept-task cancellation is expected force-path control flow.
    pure preexistingAcceptError?

/-- Initiate shutdown (idempotently), then join the accept loop and every
accepted connection.  The default deadline bounds the whole cooperative drain;
at expiry, remaining task owners are cancelled and all retained sockets begin a
bounded write-side shutdown concurrently.  Passing `none` deliberately requests
an unbounded graceful wait. `IO.cancel` is cooperative: if user code ignores
cancellation past the forced-join bound, `wait` throws and retains that exact
owner so a later `wait` can still observe it rather than orphaning the task. -/
def wait (server : Server) (drainTimeoutMs : Option Nat := some 30000) : IO Unit := do
  shutdown server
  -- A graceful waiter never prevents a second caller from forcing shutdown.
  -- Serialize only retirement, then recheck after any concurrent retiree.
  discard <| waitOwnedTasks server drainTimeoutMs
  let error? ← server.retirement.atomically do
    if ← ownedTasksFinished server then
      joinFinishedOwners server
    else
      forceRetireOwners server
  match error? with
  | none => pure ()
  | some err => throw err

end Rest
end Tls
end Grpc
