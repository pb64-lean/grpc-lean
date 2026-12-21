module

public import Std.Async.TCP
public import Std.Async.Timer
public import Std.Sync.CancellationToken
public import Std.Sync.Channel

public import Http2.CancellationToken
public import Grpc.Http2.Connection
public import Http2.Tls.Session
public import Http2.WriterBudget
public import Grpc.Internal.Async
import Grpc.Tls.ServerConfig

public section

namespace Grpc
namespace Http2
namespace Server

private def ofHttp2 {α} (result : Except _root_.Http2.Error α) : Except Status α :=
  match result with
  | .ok value => .ok value
  | .error error => .error (Status.ofHttp2Error error)

open Std
open Std.Net
open Std.Async
open Grpc.Internal (RetainedTask StateChange deadlineAfterMs gatedTask)

structure Config where
  address : SocketAddress := .v4 {
    addr := IPv4Addr.ofParts 127 0 0 1,
    port := 50051
  }
  backlog : UInt32 := 1024
  readSize : UInt64 := 16384
  writerLimits : _root_.Http2.WriterLimits := {}
  noDelay : Bool := true
  /-- The HTTP/2 limit on concurrent open streams advertised to the peer. -/
  maxConcurrentStreams : Option Nat := some 100
  /-- Positive per-connection bound on starting, active and retiring RPCs.
  Defaults to twice the HTTP/2 limit (at least one), or 200 if omitted. -/
  maxCallOwners : Option Nat := none
  maxHeaderListSize : Option Nat := none
  /-- Milliseconds between server-initiated keepalive PINGs; `none` disables keepalive. -/
  keepaliveIntervalMs : Option Nat := none
  /-- Milliseconds to wait for a keepalive PING ack before closing the connection. -/
  keepaliveTimeoutMs : Nat := 20000
  deriving Inhabited

/-- Why a managed connection is being torn down.  Every teardown path records one,
so a connection that dies is attributable both to the peer (through the GOAWAY the
cause is rendered into) and locally (through `closedConnections`). -/
inductive CloseCause where
  /-- The peer closed its side, or the connection drained after our GOAWAY. -/
  | peerClosed
  /-- Local graceful shutdown; the drain path already sent GOAWAY(NO_ERROR). -/
  | serverShutdown
  /-- The peer never acknowledged a keepalive PING within the timeout. -/
  | keepaliveTimeout
  /-- The connection hit an HTTP/2 or gRPC connection error. -/
  | protocolError (error : Connection.ProcessError)
  /-- The connection task itself failed (socket write, preface encoding, ...). -/
  | transportError (message : String)
  deriving Inhabited, Repr

namespace CloseCause

/-- Whether the peer should be told about this cause with a GOAWAY.  A peer that
already closed cannot read one. -/
def notifiesPeer : CloseCause → Bool
  | .peerClosed => false
  | _ => true

/-- GOAWAY error code for the cause.  A keepalive timeout is not a protocol
violation by either endpoint — RFC 9113 §6.8 has no code for "peer stopped
answering", and NO_ERROR plus debug data says "going away, here is why" without
libelling the peer's framing. -/
def errorCode : CloseCause → _root_.Http2.ErrorCode
  | .peerClosed => _root_.Http2.ErrorCode.noError
  | .serverShutdown => _root_.Http2.ErrorCode.noError
  | .keepaliveTimeout => _root_.Http2.ErrorCode.noError
  | .protocolError error => error.errorCode
  | .transportError _ => _root_.Http2.ErrorCode.internalError

/-- Human-readable cause, carried as GOAWAY debug data and kept in `closedConnections`. -/
def describe : CloseCause → String
  | .peerClosed => "peer closed the connection"
  | .serverShutdown => "server shutdown"
  | .keepaliveTimeout => "keepalive ping timeout"
  | .protocolError error => error.message
  | .transportError message => "connection task failed: " ++ message

end CloseCause

/-- One finished connection and why it finished; kept in a bounded ring so a dying
connection leaves an attributable local record. -/
structure ClosedConnection where
  id : Nat
  cause : CloseCause
  deriving Inhabited, Repr

/-- One FIFO owner of a plaintext connection's write side.  Producers only
enqueue bytes; the `Async` task is the sole socket writer and therefore preserves
HTTP/2 frame order without ever parking an RPC or connection worker on TCP
backpressure. -/
structure SocketWriter where
  outbound : Std.CloseableChannel ByteArray
  task : AsyncTask Unit
  budget : _root_.Http2.WriterBudget
  stopToken : Std.CancellationToken
  onError : IO.Error → IO Unit

structure ActiveConnection where
  id : Nat
  client : TCP.Socket.Client
  stateMutex : Std.Mutex Connection.State
  stopToken : Std.CancellationToken
  /-- Set by whichever teardown path fires first; read by `finishManagedClient`. -/
  closeCause : IO.Ref (Option CloseCause)
  /-- Present for h2c. TLS has its own record writer and leaves this `none`. -/
  plainWriter : Option SocketWriter
  /-- The TLS session, published once its handshake completes.  Teardown bytes for
  such a connection must be sealed through it; writing a GOAWAY straight to the
  socket would put plaintext on an encrypted stream.  Stays `none` for h2c and for
  a TLS connection that died before it had a session — in both cases there is
  nothing to seal and nothing the peer could read. -/
  tlsSession : IO.Ref (Option _root_.Http2.Tls.ServerSession)

/-- The exact accepted computation and one reusable completion event.
The handle owns the socket and every continuation serving it. -/
structure ConnectionTask extends RetainedTask (Except IO.Error Unit) where
  id : Nat

structure Server where
  socket : TCP.Socket.Server
  localAddress : SocketAddress
  config : Config
  shutdownToken : Option Std.CancellationToken := none
  acceptTask : Option (RetainedTask (Except IO.Error Unit)) := none
  private activeChanged : StateChange
  activeConnections : Option (Std.Mutex (Array ActiveConnection)) := none
  connectionTasks : Option (Std.Mutex (Array ConnectionTask)) := none
  nextConnectionId : Option (IO.Ref Nat) := none
  /-- Bounded record of the most recently finished connections and their causes. -/
  closedConnections : Option (Std.Mutex (Array ClosedConnection)) := none

def ipv4Address (a b c d : UInt8) (port : UInt16) : SocketAddress :=
  .v4 { addr := IPv4Addr.ofParts a b c d, port := port }

def loopback (port : UInt16) : SocketAddress :=
  ipv4Address 127 0 0 1 port

def anyIPv4 (port : UInt16) : SocketAddress :=
  ipv4Address 0 0 0 0 port

private def validateConfig (config : Config) : IO Unit := do
  unless config.writerLimits.maxBytes > 0 && config.writerLimits.maxItems > 0 do
    throw (IO.userError "gRPC writer bounds must be positive")
  if config.readSize == 0 then
    throw (IO.userError "gRPC HTTP/2 readSize must be positive")
  let maximumSettingValue : Nat := 4294967295
  if config.maxConcurrentStreams.any (· > maximumSettingValue) then
    throw (IO.userError "gRPC HTTP/2 maxConcurrentStreams exceeds the SETTINGS wire range")
  if config.maxCallOwners == some 0 then
    throw (IO.userError "gRPC maxCallOwners must be positive")
  if config.maxHeaderListSize.any (· > maximumSettingValue) then
    throw (IO.userError "gRPC HTTP/2 maxHeaderListSize exceeds the SETTINGS wire range")
  if config.keepaliveIntervalMs == some 0 then
    throw (IO.userError "gRPC HTTP/2 keepaliveIntervalMs must be positive")
  if config.keepaliveTimeoutMs == 0 then
    throw (IO.userError "gRPC HTTP/2 keepaliveTimeoutMs must be positive")

private def configuredReceiveLimit (registry : Registry) : Nat :=
  registry.maxReceiveMessageSize.getD Message.defaultMaxDecompressedSize

private def configuredSendLimit (registry : Registry) : Nat :=
  registry.maxSendMessageSize.getD Message.defaultMaxDecompressedSize

private def validateRegistryLimits (registry : Registry) : IO Unit := do
  if Message.prefixLength + configuredReceiveLimit registry >
      _root_.Http2.Connection.maximumWindowSize then
    throw (IO.userError "gRPC receive message limit exceeds the HTTP/2 stream-window range")
  if configuredSendLimit registry > Message.maxWireLength then
    throw (IO.userError "gRPC send message limit exceeds the 32-bit wire-length range")

def bind (config : Config := {}) : IO Server := do
  validateConfig config
  let socket ← TCP.Socket.Server.mk
  socket.bind config.address
  socket.listen config.backlog
  if config.noDelay then
    socket.noDelay
  let localAddress ← socket.getSockName
  pure { socket, localAddress, config, activeChanged := ← StateChange.new }

def processErrorDebugData (error : Connection.ProcessError) : ByteArray :=
  error.message.toUTF8

def errorGoAwayFrame (state : Connection.State) (error : Connection.ProcessError) :
    Except Status _root_.Http2.Frame :=
  ofHttp2 <| _root_.Http2.GoAway.frame state.protocol.lastPeerStreamId
    error.errorCode (processErrorDebugData error)

def errorGoAwayBytes (state : Connection.State) (error : Connection.ProcessError) :
    Except Status ByteArray := do
  let frame ← errorGoAwayFrame state error
  ofHttp2 <| _root_.Http2.Frame.encode frame

def gracefulGoAwayFrame (state : Connection.State) : Except Status _root_.Http2.Frame :=
  ofHttp2 <| _root_.Http2.GoAway.frame state.protocol.lastPeerStreamId _root_.Http2.ErrorCode.noError

def gracefulGoAwayBytes (state : Connection.State) : Except Status ByteArray := do
  let frame ← gracefulGoAwayFrame state
  ofHttp2 <| _root_.Http2.Frame.encode frame

private def ofStatusExcept (result : Except Status α) : IO α :=
  match result with
  | .ok value => pure value
  | .error status => throw (IO.userError status.messageD)

/-- Milliseconds a connection teardown waits for the write side to drain before it
abandons the attempt and lets the handle go. -/
private def closeFlushTimeoutMs : Nat := 200

/-- A timed-out native shutdown can still hold the socket until libuv settles. -/
private def closeConnectionSocket (client : TCP.Socket.Client) : Std.Async.Async Unit := do
  try
    Grpc.Internal.retireTaskWithin (← Async.toIO client.shutdown) closeFlushTimeoutMs
  catch _ =>
    pure ()

private def socketWriterLoop (client : TCP.Socket.Client)
    (outbound : Std.CloseableChannel ByteArray) (budget : _root_.Http2.WriterBudget)
    (onError : IO.Error → IO Unit) :
    Std.Async.Async Unit := do
  -- Async's repeat loop releases each completed iteration. Recursive binds
  -- retain a task per suspension until a long-lived connection closes.
  repeat
    let next ← match ← outbound.tryRecv with
      | some bytes => pure (some bytes)
      | none => await (← outbound.recv)
    let some bytes := next | return
    -- Send up to 16 already-queued buffers in FIFO order. Each keeps
    -- its byte and item reservation until the vectored write settles.
    let mut batch := #[bytes]
    for _ in [1:16] do
      let some queued ← outbound.tryRecv | break
      batch := batch.push queued
    let outcome ← try client.sendAll batch; pure (Except.ok ())
      catch error => pure (Except.error error)
    -- Stop admission before returning any space from a failed write.
    if let .error _ := outcome then
      budget.close
      discard <| outbound.close.toBaseIO
    for item in batch do budget.release item.size
    if let .error err := outcome then
      for _ in [:budget.limits.maxItems] do
        let some queued ← outbound.tryRecv | break
        budget.release queued.size
      onError err
      return

private def startSocketWriter (client : TCP.Socket.Client)
    (limits : _root_.Http2.WriterLimits) (stopToken : Std.CancellationToken)
    (onError : IO.Error → IO Unit) : IO SocketWriter := do
  let outbound ← Std.CloseableChannel.new
  let budget ← _root_.Http2.WriterBudget.create limits
  let task ← Std.Async.Async.toIO (socketWriterLoop client outbound budget onError)
  pure { outbound, task, budget, stopToken, onError }

/-- Non-blocking producer side of a plaintext connection writer. -/
private def sendBytes (writer : SocketWriter) (bytes : ByteArray) : IO Unit := do
  unless bytes.isEmpty do
    unless ← writer.budget.reserve bytes.size do
      writer.budget.close
      discard <| writer.outbound.close.toBaseIO
      for _ in [:writer.budget.limits.maxItems] do
        let some queued ← writer.outbound.tryRecv | break
        writer.budget.release queued.size
      -- Enqueue runs outside the protocol mutex. Record the transport error
      -- and wake blocked authorizers before signalling the connection loop.
      let error := IO.userError "gRPC server writer queue capacity exceeded"
      writer.onError error
      throw error
    unless ← writer.outbound.trySend bytes do
      writer.budget.release bytes.size
      let error := IO.userError "gRPC server writer closed"
      writer.onError error
      throw error

private def drainSocketWriter (writer : SocketWriter) : Std.Async.Async Unit := do
  writer.budget.close
  discard <| writer.outbound.close.toBaseIO
  Grpc.Internal.retireTaskWithin writer.task closeFlushTimeoutMs
  for _ in [:writer.budget.limits.maxItems] do
    let some queued ← writer.outbound.tryRecv | break
    writer.budget.release queued.size

/-- Put teardown bytes on a connection's wire: through the plaintext FIFO writer
for h2c, sealed through the record writer for TLS. -/
private def sendConnectionBytes (plainWriter? : Option SocketWriter)
    (tls? : Option _root_.Http2.Tls.ServerSession) (bytes : ByteArray) : IO Unit :=
  match tls? with
  | none =>
      match plainWriter? with
      | none => pure ()
      | some writer => sendBytes writer bytes
  | some session => session.send bytes

/-- Retire a connection's transport. For TLS the record queue is closed and its
writer is cooperatively drained first; a short bound cancels a writer stalled on
a non-reading peer before the bounded write-side shutdown. -/
private def retireConnection (plainWriter? : Option SocketWriter)
    (tls? : Option _root_.Http2.Tls.ServerSession)
    (client : TCP.Socket.Client) : Std.Async.Async Unit := do
  match plainWriter?, tls? with
  | some writer, _ => drainSocketWriter writer
  | none, none => pure ()
  | none, some session => return ← session.close
  closeConnectionSocket client

private def getConnectionState (stateMutex : Std.Mutex Connection.State) : IO Connection.State :=
  stateMutex.atomically get

private def sendInitialSettings (stateMutex : Std.Mutex Connection.State)
    (send : ByteArray → IO Unit) : Async Unit := do
  let result ← Connection.commitFramesAsync stateMutex (Connection.emitEncoded send) do
    let state ← get
    pure <| (ofHttp2 (_root_.Http2.Connection.initialSettingsFrame state.protocol)).map (#[·])
  ofStatusExcept result

private def sendGoAway (writer : SocketWriter) (stateMutex : Std.Mutex Connection.State)
    (error : Connection.ProcessError) : Async Unit := do
  discard <| Connection.commitFramesAsync stateMutex (Connection.emitEncoded (sendBytes writer)) do
    let state ← get
    if !state.protocol.prefaceReceived then return .ok #[]
    pure <| (errorGoAwayFrame state error).map (#[·])

/-- The state retains only the stop token, never a reference to its own
connection mutex. Cancellation detaches selectors before delivering wakes. -/
private def wakeDrainedReader (token : Std.CancellationToken) : BaseIO Unit := do
  discard <| _root_.Http2.CancellationToken.cancel token .shutdown

private def sendGracefulGoAway (connection : ActiveConnection) : Async Unit := do
  let send (bytes : ByteArray) : IO Unit := do
    sendConnectionBytes connection.plainWriter (← connection.tlsSession.get) bytes
  let result ← Connection.commitFramesAsync connection.stateMutex (Connection.emitEncoded send) do
    let state ← get
    if state.protocol.localGoAwayLastStream?.isSome then return .ok #[]
    match ofHttp2 <| _root_.Http2.Connection.beginGoAway state.protocol with
    | .error status => pure (.error status)
    | .ok (protocol, frame) =>
        set { state with protocol, onDrain := some (wakeDrainedReader connection.stopToken) }
        pure (.ok (if protocol.prefaceReceived then #[frame] else #[]))
  ofStatusExcept result

/-- Claim the GOAWAY and its writer position together. A fatal error may
tighten a graceful shutdown once while retaining the last stream bound. -/
private def sendCauseGoAway (plainWriter? : Option SocketWriter)
    (tls? : Option _root_.Http2.Tls.ServerSession)
    (stateMutex : Std.Mutex Connection.State) (cause : CloseCause) : Async Unit := do
  if !cause.notifiesPeer then return
  let emit := Connection.emitEncoded (sendConnectionBytes plainWriter? tls?)
  discard <| Connection.commitFramesAsync stateMutex emit do
    let state ← get
    let fatal := cause.errorCode != _root_.Http2.ErrorCode.noError
    let eligible :=
      if fatal then !state.terminalGoAwaySent
      else state.protocol.localGoAwayLastStream?.isNone
    if !state.protocol.prefaceReceived || !eligible then return .ok #[]
    match ofHttp2 <| _root_.Http2.Connection.beginGoAway state.protocol cause.errorCode
        cause.describe.toUTF8 with
    | .error status => pure (.error status)
    | .ok (protocol, frame) =>
        set { state with protocol, terminalGoAwaySent := state.terminalGoAwaySent || fatal }
        pure (.ok #[frame])

/-- Record the first cause reported for a connection; later reports lose. -/
private def reportCloseCause (closeCause : IO.Ref (Option CloseCause)) (cause : CloseCause) :
    IO Unit :=
  closeCause.modify fun
    | some existing => some existing
    | none => some cause

/-- How many finished connections `closedConnections` keeps. -/
private def maxRecordedClosedConnections : Nat := 64

private def recordClosedConnection (server : Server) (id : Nat) (cause : CloseCause) :
    IO Unit := do
  match server.closedConnections with
  | none => pure ()
  | some closedMutex =>
      closedMutex.atomically do
        modify fun closed =>
          let closed := closed.push { id := id, cause := cause }
          if closed.size > maxRecordedClosedConnections then
            closed.extract (closed.size - maxRecordedClosedConnections) closed.size
          else
            closed

/-- The most recently finished connections and why each one finished.  A connection
that dies for any reason — protocol error, keepalive timeout, or a failure of the
connection task itself — leaves an entry here. -/
def closedConnectionRecords (server : Server) : IO (Array ClosedConnection) := do
  match server.closedConnections with
  | none => pure #[]
  | some closedMutex => closedMutex.atomically get

private def initialConnectionState (registry : Registry) (config : Config)
    (state : Connection.State) :
    Connection.State :=
  let receiveWindow := Nat.min _root_.Http2.Connection.maximumWindowSize
    (Message.prefixLength + configuredReceiveLimit registry + 65536)
  let initial := Connection.initialState config.maxConcurrentStreams
    config.maxHeaderListSize receiveWindow config.maxCallOwners
  {
    state with
    protocol := initial.protocol
    maxCallOwners := initial.maxCallOwners
    maxPendingResponseBytes := Message.prefixLength + configuredSendLimit registry
  }

private def newConnectionStateMutex (registry : Registry) (config : Config)
    (state : Connection.State) :
    IO (Std.Mutex Connection.State) :=
  Std.Mutex.new (initialConnectionState registry config state)

private def installDeadlineScheduler (stateMutex : Std.Mutex Connection.State) : IO Unit := do
  let installed ← stateMutex.atomically do
    pure (← get).deadlineScheduler.isSome
  unless installed do
    let scheduler ← Connection.DeadlineScheduler.new
    stateMutex.atomically do
      modify fun state => { state with deadlineScheduler := some scheduler }

private def nextActiveConnectionId (server : Server) : IO Nat := do
  match server.nextConnectionId with
  | none => pure 0
  | some ref =>
      let id ← ref.get
      ref.set (id + 1)
      pure id

private def registerActiveConnection (server : Server) (id : Nat)
    (client : TCP.Socket.Client)
    (stateMutex : Std.Mutex Connection.State) (stopToken : Std.CancellationToken)
    (closeCause : IO.Ref (Option CloseCause))
    (plainWriter : Option SocketWriter)
    (tlsSession : IO.Ref (Option _root_.Http2.Tls.ServerSession)) :
    IO (Option ActiveConnection) := do
  match server.activeConnections with
  | none => pure none
  | some connectionsMutex =>
      let connection : ActiveConnection := {
        id := id,
        client := client,
        stateMutex := stateMutex,
        stopToken := stopToken,
        closeCause := closeCause,
        plainWriter := plainWriter,
        tlsSession := tlsSession
      }
      connectionsMutex.atomically do
        let connections ← get
        set (connections.push connection)
      server.activeChanged.notify
      pure (some connection)

private def unregisterActiveConnection (server : Server)
    (connection? : Option ActiveConnection) : IO Unit := do
  match server.activeConnections, connection? with
  | some connectionsMutex, some connection =>
      connectionsMutex.atomically do
        let connections ← get
        set (connections.filter fun active => active.id != connection.id)
      server.activeChanged.notify
  | _, _ => pure ()

private def activeConnectionSnapshot (server : Server) : IO (Array ActiveConnection) := do
  match server.activeConnections with
  | none => pure #[]
  | some connectionsMutex => connectionsMutex.atomically get

private def retainConnectionTask (server : Server) (owner : ConnectionTask) : BaseIO Unit := do
  match server.connectionTasks with
  | none => pure ()
  | some tasksMutex =>
      tasksMutex.atomically do
        modify fun tasks => tasks.push owner

private def connectionTaskSnapshot (server : Server) : IO (Array ConnectionTask) := do
  match server.connectionTasks with
  | none => pure #[]
  | some tasksMutex => tasksMutex.atomically get

/-- Observe and remove completed owners without ever blocking while holding the
registry mutex. Connection-level transport failures remain connection-local. -/
private def pruneFinishedConnectionTasks (server : Server) : IO Unit := do
  let owners ← connectionTaskSnapshot server
  let mut finishedIds : Std.HashSet Nat := {}
  for owner in owners do
    if ← IO.hasFinished owner.task then
      match owner.task.get with
      | .ok () => pure ()
      | .error _ => pure ()
      finishedIds := finishedIds.insert owner.id
  unless finishedIds.isEmpty do
    match server.connectionTasks with
    | none => pure ()
    | some tasksMutex =>
        tasksMutex.atomically do
          modify fun tasks => tasks.filter fun owner => !(finishedIds.contains owner.id)

/-- After the accept owner retires this snapshot is a publication fence.
Observe every retained owner against the same deadline. Keep unfinished
handles visible for diagnostics and subsequent waits. -/
private def waitConnectionTasksUntil (server : Server) (deadline : Option MonoInstantNs) :
    Async Bool := do
  for owner in ← connectionTaskSnapshot server do
    unless ← owner.waitUntil deadline do break
  pruneFinishedConnectionTasks server
  return (← connectionTaskSnapshot server).isEmpty

/-- Extra bound after the graceful drain deadline for the exact connection
owners to run their one cleanup path.  TLS teardown can consume two separate
200 ms transport bounds (retiring an in-flight handshake send, then shutting
down the socket), so leave enough scheduling margin for loaded CI workers. -/
private def ownerCleanupTimeoutMs : Nat := 3000

/-- Registration can race the shutdown snapshot. Apply the same graceful
transition and writer-failure handling on either side of that race. -/
private def signalConnectionShutdown (connection : ActiveConnection) : Async Unit := do
  try
    sendGracefulGoAway connection
  catch err =>
    reportCloseCause connection.closeCause (.transportError (toString err))
    Connection.signalCancelActiveShared connection.stateMutex
    discard <| _root_.Http2.CancellationToken.cancel connection.stopToken .shutdown

private def signalActiveConnectionsShutdown (server : Server) : Async Unit := do
  for connection in ← activeConnectionSnapshot server do
    signalConnectionShutdown connection

private inductive ConnectionEvent where
  | received (chunk? : Option ByteArray)
  | stop

/-- Race shutdown against readability without consuming bytes. The socket's
sole reader starts a receive only after the race has been cleaned up. A
synchronous callback can run on the libuv thread, so it only forwards the
result. Neither receiving nor cancelling may run in that callback. -/
private def readable (client : TCP.Socket.Client) : Selector Bool where
  -- An eager probe would arm and cancel a second libuv read on every miss.
  tryFn := pure none
  registerFn waiter := do
    let ready ← client.native.waitReadable
    BaseIO.chainTask ready.result? (sync := true) fun result =>
      waiter.race (pure ()) fun promise =>
        promise.resolve (result.getD (.error (IO.userError "socket readiness promise dropped")))
  unregisterFn := client.native.cancelRecv

private def nextConnectionEvent (config : Config) (client : TCP.Socket.Client)
    (stopToken : Std.CancellationToken) : Async ConnectionEvent := do
  let ready ← Selectable.one #[
    .case (readable client) fun openSocket => pure (some openSocket),
    .case (Grpc.Internal.safeTokenSelector stopToken) fun _ => pure none
  ]
  match ready with
  | none => return .stop
  | some false => return .received none
  | some true => return .received (← client.recv? config.readSize)

private def serveClientLoop (registry : Registry) (config : Config)
    (client : TCP.Socket.Client) (writer : SocketWriter)
    (stateMutex : Std.Mutex Connection.State) (stopToken : Std.CancellationToken) :
    Std.Async.Async Connection.State := do
  repeat
    match ← nextConnectionEvent config client stopToken with
    | .stop => return ← Connection.cancelActiveSharedOwned stateMutex .shutdown
    | .received none => return ← Connection.cancelActiveSharedOwned stateMutex
    | .received (some chunk) =>
      if chunk.isEmpty then continue
      if let .error status ← Connection.processBytesEncodedSharedWithOwned
          registry stateMutex chunk (sendBytes writer) then
        sendGoAway writer stateMutex status
        return ← Connection.cancelActiveSharedOwned stateMutex

private def keepalivePingPayload : ByteArray :=
  ByteArray.mk #[0x67, 0x72, 0x70, 0x63, 0x6c, 0x65, 0x61, 0x6e]

private def sendKeepalivePing (send : ByteArray -> IO Unit)
    (stateMutex : Std.Mutex Connection.State) : Async Bool := do
  let result ← Connection.commitFramesAsync stateMutex (Connection.emitEncoded send) do
    let state ← get
    if state.closing then return .error (Status.cancelled "HTTP/2 connection is closing")
    match ofHttp2 <| _root_.Http2.Ping.frame keepalivePingPayload with
    | .error status => pure (.error status)
    | .ok ping =>
        set { state with pendingKeepalivePing := some keepalivePingPayload }
        pure (.ok #[ping])
  pure result.isOk

private inductive KeepaliveEvent where
  | tick
  | stop

/-- Suspend for `ms` milliseconds or until the stop token fires, whichever comes
first. Suspends cooperatively (no parked worker) and reacts to shutdown at once. -/
private def keepaliveWait (stopToken : Std.CancellationToken) (ms : Nat) :
    Std.Async.Async KeepaliveEvent := do
  let deadline ← deadlineAfterMs (some ms)
  let stop ← Grpc.Internal.selectUntil (Grpc.Internal.safeTokenSelector stopToken) deadline
  return if stop.isSome then .stop else .tick

/-- Periodically PING the peer; if an ack does not arrive within the timeout, cancel all
active work and stop the connection. Detects peers that vanished behind NAT/LB idle
timeouts (and clients that never complete the handshake). -/
private partial def keepaliveLoop (send : ByteArray -> IO Unit)
    (stateMutex : Std.Mutex Connection.State) (stopToken : Std.CancellationToken)
    (closeCause : IO.Ref (Option CloseCause)) (intervalMs timeoutMs : Nat) :
    Std.Async.Async Unit := do
  match ← keepaliveWait stopToken intervalMs with
  | .stop => pure ()
  | .tick =>
    if !(← sendKeepalivePing send stateMutex) then
      pure ()
    else
      match ← keepaliveWait stopToken timeoutMs with
      | .stop => pure ()
      | .tick =>
          let pending ← stateMutex.atomically do
            let state ← get
            pure state.pendingKeepalivePing
          match pending with
          | some payload =>
              if payload == keepalivePingPayload then do
                -- Record before cancelling: the connection loop wakes on the token and
                -- must find the cause already there to put it in its GOAWAY.
                reportCloseCause closeCause CloseCause.keepaliveTimeout
                Connection.signalCancelActiveShared stateMutex
                discard <| _root_.Http2.CancellationToken.cancel stopToken
                  (reason := Std.CancellationReason.shutdown)
              else
                keepaliveLoop send stateMutex stopToken closeCause intervalMs timeoutMs
          | none =>
              keepaliveLoop send stateMutex stopToken closeCause intervalMs timeoutMs

private def spawnKeepalive (config : Config) (send : ByteArray -> IO Unit)
    (stateMutex : Std.Mutex Connection.State) (stopToken : Std.CancellationToken)
    (closeCause : IO.Ref (Option CloseCause)) :
    IO (Option (Task (Except IO.Error Unit))) := do
  match config.keepaliveIntervalMs with
  | none => pure none
  | some intervalMs =>
      let task ← Std.Async.Async.toIO
        (keepaliveLoop send stateMutex stopToken closeCause intervalMs
          config.keepaliveTimeoutMs)
      pure (some task)

private def serveClientWithStateMutex (registry : Registry) (config : Config)
    (client : TCP.Socket.Client) (stateMutex : Std.Mutex Connection.State) :
    Std.Async.Async Connection.State := do
  let writerFailure ← IO.mkRef (none : Option IO.Error)
  let stopToken ← Std.CancellationToken.new
  let closeCause ← IO.mkRef (none : Option CloseCause)
  let keepaliveTask ← IO.mkRef (none : Option (Task (Except IO.Error Unit)))
  let writer ← startSocketWriter client config.writerLimits stopToken fun err => do
    writerFailure.modify fun first => first <|> some err
    Connection.signalCancelActiveShared stateMutex
    discard <| _root_.Http2.CancellationToken.cancel stopToken
      (reason := Std.CancellationReason.shutdown)
  let outcome ← try
      installDeadlineScheduler stateMutex
      if config.noDelay then client.noDelay
      sendInitialSettings stateMutex (sendBytes writer)
      keepaliveTask.set (← spawnKeepalive config (sendBytes writer)
        stateMutex stopToken closeCause)
      Except.ok <$> serveClientLoop registry config client writer stateMutex stopToken
    catch err => pure (Except.error err)
  discard <| _root_.Http2.CancellationToken.cancel stopToken .shutdown
  if let some task ← keepaliveTask.get then
    try Async.ofAsyncTask task catch _ => pure ()
  -- Drain the writer exactly once, even on setup or late write failure.
  let state ← try
      match outcome with
      | .ok state =>
        if let some cause ← closeCause.get then sendCauseGoAway (some writer) none stateMutex cause
        pure state
      | .error err =>
        -- Setup can fail before the read loop reaches its owned-cancel path.
        discard <| Connection.cancelActiveSharedOwned stateMutex
        throw err
    finally drainSocketWriter writer
  if let some err ← writerFailure.get then throw err
  return state

/-- Per-connection event loop. Runs in `Async`: while idle (waiting for bytes or the
stop token) the loop suspends cooperatively instead of parking a worker thread, so
idle connections cost no threads. _root_.Http2.Frame processing only enqueues outbound bytes;
the connection's sole `Async` writer owns all potentially backpressured sends. -/
private def serveManagedClientLoop (registry : Registry) (config : Config)
    (client : TCP.Socket.Client) (writer : SocketWriter)
    (stateMutex : Std.Mutex Connection.State)
    (stopToken : Std.CancellationToken) (closeCause : IO.Ref (Option CloseCause)) :
    Std.Async.Async Connection.State := do
  repeat
    match ← nextConnectionEvent config client stopToken with
    | .stop =>
      -- Whoever cancelled the token recorded why; a bare shutdown did not.
      reportCloseCause closeCause CloseCause.serverShutdown
      return ← Connection.cancelActiveSharedOwned stateMutex .shutdown
    | .received none =>
      reportCloseCause closeCause CloseCause.peerClosed
      return ← Connection.cancelActiveSharedOwned stateMutex
    | .received (some chunk) =>
      unless chunk.isEmpty do
        if let .error status ← Connection.processBytesEncodedSharedWithOwned
            registry stateMutex chunk (sendBytes writer) then
          -- The GOAWAY naming this status, and the socket close behind it, are
          -- emitted once by finishManagedClient for every teardown path.
          reportCloseCause closeCause (CloseCause.protocolError status)
          return ← Connection.cancelActiveSharedOwned stateMutex
      if Connection.isDrainedAfterOutboundGoAway (← getConnectionState stateMutex) then
        reportCloseCause closeCause CloseCause.serverShutdown
        return ← getConnectionState stateMutex

private def serveFreshClient (registry : Registry) (config : Config)
    (client : TCP.Socket.Client) : Std.Async.Async Connection.State := do
  validateConfig config
  validateRegistryLimits registry
  let stateMutex ← newConnectionStateMutex registry config
    (Connection.initialState config.maxConcurrentStreams config.maxHeaderListSize)
  serveClientWithStateMutex registry config client stateMutex

def serveClient (registry : Registry) (config : Config) (client : TCP.Socket.Client) :
    Std.Async.Async Unit := do
  discard <| serveFreshClient registry config client
  closeConnectionSocket client

def acceptOne (server : Server) (registry : Registry) : Std.Async.Async Unit := do
  let client ← server.socket.accept
  serveClient registry server.config client

/-- Single teardown point for a managed connection: stop the helpers, tell the peer
why the connection is ending, record that reason locally, then retire the socket.
The GOAWAY precedes the close so the peer attributes the EOF instead of guessing. -/
private def finishManagedClient (server : Server) (id : Nat) (client : TCP.Socket.Client)
    (writer : SocketWriter)
    (stateMutex : Std.Mutex Connection.State) (stopToken : Std.CancellationToken)
    (connection? : Option ActiveConnection) (closeCause : IO.Ref (Option CloseCause))
    (keepaliveTask? : Option (Task (Except IO.Error Unit))) : Std.Async.Async Unit := do
  discard <| _root_.Http2.CancellationToken.cancel stopToken
    (reason := Std.CancellationReason.shutdown)
  match keepaliveTask? with
  | none => pure ()
  | some task =>
      try Std.Async.Async.ofAsyncTask task catch _ => pure ()
  -- Join both active and retiring calls inside the retained connection
  -- owner. An uncooperative task keeps this exact owner registered and
  -- is reported by finite Server.wait.
  discard <| Connection.cancelActiveSharedOwned stateMutex
  let cause := (← closeCause.get).getD CloseCause.peerClosed
  recordClosedConnection server id cause
  sendCauseGoAway (some writer) none stateMutex cause
  unregisterActiveConnection server connection?
  -- Queue GOAWAY behind every admitted response. Drain before sending FIN,
  -- including when the peer has half-closed its own write side.
  retireConnection (some writer) none client

private def serveManagedClient (server : Server) (registry : Registry) (id : Nat)
    (client : TCP.Socket.Client) (writer : SocketWriter)
    (stateMutex : Std.Mutex Connection.State)
    (stopToken : Std.CancellationToken) (connection? : Option ActiveConnection)
    (closeCause : IO.Ref (Option CloseCause))
    (retained : Option Unit) : Async Unit := do
  let keepaliveTask ← IO.mkRef (none : Option (Task (Except IO.Error Unit)))
  let runError? ← try
      -- The publication gate is part of the owned computation.  Even if its
      -- publisher fails, the catch below still reaches the one cleanup owner.
      let some () := retained | throw (IO.userError "connection task owner gate was dropped")
      installDeadlineScheduler stateMutex
      if server.config.noDelay then
        client.noDelay
      sendInitialSettings stateMutex (sendBytes writer)
      keepaliveTask.set (← spawnKeepalive server.config (sendBytes writer)
        stateMutex stopToken closeCause)
      discard <| serveManagedClientLoop registry server.config client writer stateMutex stopToken closeCause
      pure none
    catch err =>
      -- Do not let the connection die anonymously: the failure becomes the
      -- GOAWAY the peer reads and the local close record.
      reportCloseCause closeCause (CloseCause.transportError (toString err))
      pure (some err)
  -- Exactly one path records, unregisters, drains, and retires this connection.
  finishManagedClient server id client writer stateMutex stopToken connection? closeCause (← keepaliveTask.get)
  match runError? with
  | none => pure ()
  | some err => throw err

private def spawnManagedClient (server : Server) (registry : Registry)
    (client : TCP.Socket.Client) (shutdownToken : Std.CancellationToken) : Async Unit := do
  let id ← nextActiveConnectionId server
  let stateMutex ← newConnectionStateMutex registry server.config
    (Connection.initialState server.config.maxConcurrentStreams server.config.maxHeaderListSize)
  let stopToken ← Std.CancellationToken.new
  let closeCause ← IO.mkRef (none : Option CloseCause)
  let tlsSession ← IO.mkRef (none : Option _root_.Http2.Tls.ServerSession)
  let writer ← startSocketWriter client server.config.writerLimits stopToken fun err => do
    reportCloseCause closeCause (CloseCause.transportError (toString err))
    Connection.signalCancelActiveShared stateMutex
    discard <| _root_.Http2.CancellationToken.cancel stopToken
      (reason := Std.CancellationReason.shutdown)
  let connection? ← registerActiveConnection server id client stateMutex stopToken closeCause
    (some writer) tlsSession
  let (retained, task) ← gatedTask <|
    serveManagedClient server registry id client writer stateMutex stopToken connection? closeCause
  retainConnectionTask server (.mk (← RetainedTask.new task) id)
  retained.resolve ()
  -- Registration precedes this check.  Therefore either the shutdown caller's
  -- active snapshot sees this connection, or this side observes the sticky
  -- token transition; an accepted child cannot start behind the drain fence.
  if ← shutdownToken.isCancelled then
    if let some connection := connection? then signalConnectionShutdown connection
  pruneFinishedConnectionTasks server

private inductive AcceptLoopEvent where
  | accepted (client : TCP.Socket.Client)
  | shutdown

private def nextAcceptLoopEvent (server : Server) (token : Std.CancellationToken) :
    Std.Async.Async AcceptLoopEvent := do
  if ← token.isCancelled then return .shutdown
  Std.Async.Selectable.one #[
    Std.Async.Selectable.case server.socket.acceptSelector fun client =>
      pure (AcceptLoopEvent.accepted client),
    Std.Async.Selectable.case (Grpc.Internal.safeTokenSelector token) fun _ =>
      pure AcceptLoopEvent.shutdown
  ]

-- Use Async's repeat loop so each accept releases its continuation before
-- the next connection. A recursive bind would keep it until shutdown.
def serveForever (server : Server) (registry : Registry) : Std.Async.Async Unit := do
  repeat
    let client ← server.socket.accept
    discard <| Std.Async.Async.toIO (serveClient registry server.config client)

/-- Accept loop as a suspending `Async` computation: between connections it holds no
worker thread, and each accepted connection is spawned as its own `Async` task. -/
private def acceptLoop (server : Server) (registry : Registry)
    (token : Std.CancellationToken) : Std.Async.Async Unit := do
  repeat
    match ← nextAcceptLoopEvent server token with
    | .shutdown => return
    | .accepted client => spawnManagedClient server registry client token

def serveUntilShutdown (server : Server) (registry : Registry)
    (token : Std.CancellationToken) : Std.Async.Async Unit := do
  let activeConnections ← Std.Mutex.new #[]
  let connectionTasks ← Std.Mutex.new #[]
  let nextConnectionId ← IO.mkRef 0
  let closedConnections ← Std.Mutex.new #[]
  let server := {
    server with
    shutdownToken := some token,
    activeConnections := some activeConnections,
    connectionTasks := some connectionTasks,
    nextConnectionId := some nextConnectionId,
    closedConnections := some closedConnections
  }
  acceptLoop server registry token
  signalActiveConnectionsShutdown server
  let connections ← activeConnectionSnapshot server
  for connection in connections do
    discard <| _root_.Http2.CancellationToken.cancel connection.stopToken
      (reason := Std.CancellationReason.shutdown)
  discard <| waitConnectionTasksUntil server none

def serve (registry : Registry) (config : Config := {}) : IO Server := do
  validateRegistryLimits registry
  let server ← bind config
  let token ← Std.CancellationToken.new
  let activeConnections ← Std.Mutex.new #[]
  let connectionTasks ← Std.Mutex.new #[]
  let nextConnectionId ← IO.mkRef 0
  let closedConnections ← Std.Mutex.new #[]
  let server := {
    server with
    shutdownToken := some token,
    activeConnections := some activeConnections,
    connectionTasks := some connectionTasks,
    nextConnectionId := some nextConnectionId,
    closedConnections := some closedConnections
  }
  let task ← Std.Async.Async.toIO (acceptLoop server registry token)
  pure { server with acceptTask := some (← RetainedTask.new task) }

/-! ## TLS

`serveTls` terminates TLS 1.3 and runs gRPC (ALPN "h2") over the encrypted
connection. Only credentials and policy are shared between handshakes. -/

/-- Static TLS server identity and policy. -/
structure TlsConfig where
  /-- DER certificates, leaf first, for the legacy Ed25519 identity. -/
  certificateChain : Array ByteArray := #[]
  /-- Ed25519 seed (32 bytes) matching the leaf certificate. -/
  signingKey : ByteArray := .empty
  /-- Must include "h2". The gRPC listener negotiates only "h2". -/
  alpnProtocols : List String := ["h2"]
  /-- A validated server identity overrides both legacy fields. -/
  identity? : Option _root_.Tls.Identity := none
  /-- Verify client certificates using the current time at each handshake. -/
  clientAuth? : Option _root_.Tls.Server.ClientAuthPolicy := none
  /-- Total time allowed for one TLS handshake, including the wait for ClientHello. -/
  handshakeTimeoutMs : Nat := 10000

private def freshTlsServerConfig (tlsConfig : TlsConfig) : IO _root_.Tls.Server.Config :=
  Grpc.Tls.ServerConfig.fresh "h2" tlsConfig.certificateChain tlsConfig.signingKey
    tlsConfig.identity? tlsConfig.clientAuth? (requireAlpn := true)

/-- HTTP/2 may already have committed END_STREAM. Fence all dispatches before
returning a synchronous send error to the stream. The session publishes that
error on its writer selector, waking the owner for connection-wide teardown. -/
private def tlsServerSend (session : _root_.Http2.Tls.ServerSession)
    (stateMutex : Std.Mutex Connection.State) (bytes : ByteArray) : IO Unit := do
  try session.send bytes
  catch err =>
    Connection.signalCancelActiveShared stateMutex
    throw err

/-- Socket readiness (including close_notify) can win selection even after the
writer has published its failure. Check again at the point of attribution. -/
private def reportTlsCloseCause (session : _root_.Http2.Tls.ServerSession)
    (closeCause : IO.Ref (Option CloseCause)) (fallback : CloseCause) : IO Unit := do
  match ← session.writerFailure? with
  | some err => reportCloseCause closeCause (.transportError (toString err))
  | none => reportCloseCause closeCause fallback

private inductive TlsConnectionEvent where
  | received (chunk? : Option ByteArray)
  | stop
  | writerFailed

private def nextTlsConnectionEvent (config : Config) (session : _root_.Http2.Tls.ServerSession)
    (stopToken : Std.CancellationToken) :
    Std.Async.Async TlsConnectionEvent := do
  if ← stopToken.isCancelled then return .stop
  -- A final read can include close_notify, but a local writer failure can
  -- also terminate the session and set peerClosed.
  if ← session.peerClosed then
    if (← session.writerFailure?).isSome then return .writerFailed
    return .received none
  Std.Async.Selectable.one #[
    Std.Async.Selectable.case (session.socket.recvSelector config.readSize) fun chunk? =>
      pure (TlsConnectionEvent.received chunk?),
    Std.Async.Selectable.case (Grpc.Internal.safeTokenSelector stopToken) fun _ =>
      pure TlsConnectionEvent.stop,
    Std.Async.Selectable.case session.writerFailureSelector fun _ =>
      pure TlsConnectionEvent.writerFailed
  ]

/-- A reader may be awaiting writer admission when the writer fails.
The retained watcher fences dispatches and
retires the failed transport independently. Return true if it did so. -/
private def watchTlsWriterFailure (session : _root_.Http2.Tls.ServerSession)
    (stateMutex : Std.Mutex Connection.State) (stopToken finalizing : Std.CancellationToken)
    (closeCause : IO.Ref (Option CloseCause)) : Std.Async.Async Bool := do
  -- Keepalive or forced stop can fire while a committed response is
  -- still waiting for TLS admission.
  -- Only the finalizer can take over transport retirement from this watcher.
  Std.Async.Selectable.one #[
    Std.Async.Selectable.case session.writerFailureSelector fun _ => pure (),
    Std.Async.Selectable.case (Grpc.Internal.safeTokenSelector finalizing) fun _ => pure ()
  ]
  -- A read-side abort also wakes the selector without a writer error.
  let some err ← session.writerFailure? | return false
  reportCloseCause closeCause (CloseCause.transportError (toString err))
  Connection.signalCancelActiveShared stateMutex
  discard <| _root_.Http2.CancellationToken.cancel stopToken
    (reason := Std.CancellationReason.shutdown)
  session.close
  return true

/-- Apply one decrypted inbound chunk to the HTTP/2 connection; `true` means the
connection should keep serving.  Shared by the event loop below and by the
handshake leftover — application bytes the peer coalesced behind its TLS
Finished flight — so both paths report causes identically. -/
private def serveTlsInboundPlaintext (registry : Registry)
    (session : _root_.Http2.Tls.ServerSession) (stateMutex : Std.Mutex Connection.State)
    (closeCause : IO.Ref (Option CloseCause)) (plaintext : ByteArray) :
    Std.Async.Async Bool := do
  match ← Connection.processBytesEncodedSharedWithOwned
      registry stateMutex plaintext (tlsServerSend session stateMutex) with
  | .ok () =>
      if Connection.isDrainedAfterOutboundGoAway (← getConnectionState stateMutex) then
        reportTlsCloseCause session closeCause .serverShutdown
        pure false
      else
        pure true
  | .error status =>
      reportTlsCloseCause session closeCause (.protocolError status)
      pure false

/-- Per-connection event loop over TLS.  Structurally the same as
`serveManagedClientLoop`, including its cause reporting: every exit records why,
and the GOAWAY naming it is emitted once by `finishManagedTlsClient` rather than
inline here, so a TLS connection dies exactly as attributably as an h2c one. -/
private partial def serveTlsClientLoop (registry : Registry) (config : Config)
    (session : _root_.Http2.Tls.ServerSession) (stateMutex : Std.Mutex Connection.State)
    (stopToken : Std.CancellationToken) (closeCause : IO.Ref (Option CloseCause)) :
    Std.Async.Async Unit := do
  match ← nextTlsConnectionEvent config session stopToken with
  | TlsConnectionEvent.stop =>
      reportTlsCloseCause session closeCause .serverShutdown
  | TlsConnectionEvent.writerFailed =>
      reportTlsCloseCause session closeCause (.transportError "TLS record writer stopped")
  | TlsConnectionEvent.received none =>
      session.receiveEOF
      reportTlsCloseCause session closeCause .peerClosed
  | TlsConnectionEvent.received (some rawChunk) =>
      match ← session.feedInbound rawChunk with
      | none =>
          -- feedInbound returns none only for authenticated close_notify.
          reportTlsCloseCause session closeCause .peerClosed
      | some plaintext =>
          unless plaintext.isEmpty do
            unless ← serveTlsInboundPlaintext registry session stateMutex closeCause plaintext do
              return
          serveTlsClientLoop registry config session stateMutex stopToken closeCause

/-- Retire the transport before joining application callbacks. A failed writer
cannot carry a GOAWAY and its watcher may already have closed it. Keep the
connection registered until its owner has finished cancellation. -/
private def finishManagedTlsClient (server : Server) (id : Nat)
    (client : TCP.Socket.Client) (session? : Option _root_.Http2.Tls.ServerSession)
    (stateMutex : Std.Mutex Connection.State) (stopToken finalizing : Std.CancellationToken)
    (connection? : Option ActiveConnection) (closeCause : IO.Ref (Option CloseCause))
    (writerWatchTask? : Option (AsyncTask Bool)) (keepaliveTask? : Option (AsyncTask Unit)) :
    Std.Async.Async Unit := do
  Connection.signalCancelActiveShared stateMutex
  discard <| _root_.Http2.CancellationToken.cancel stopToken
    (reason := Std.CancellationReason.shutdown)
  discard <| _root_.Http2.CancellationToken.cancel finalizing
  let retired ← match writerWatchTask? with
    | none => pure false
    | some task => try Std.Async.Async.ofAsyncTask task catch _ => pure false
  match keepaliveTask? with
  | none => pure ()
  | some task =>
      try Std.Async.Async.ofAsyncTask task catch _ => pure ()
  let cause := (← closeCause.get).getD CloseCause.peerClosed
  recordClosedConnection server id cause
  try
    unless retired do
      try sendCauseGoAway none session? stateMutex cause catch _ => pure ()
      -- An in-flight write can still fail after the handoff.
      retireConnection none session? client
  finally
    discard <| Connection.cancelActiveSharedOwned stateMutex
    unregisterActiveConnection server connection?

private def serveManagedTlsClient (server : Server) (registry : Registry) (config : Config)
    (tlsConfig : TlsConfig) (id : Nat) (client : TCP.Socket.Client)
    (stateMutex : Std.Mutex Connection.State) (stopToken : Std.CancellationToken)
    (connection? : Option ActiveConnection) (closeCause : IO.Ref (Option CloseCause))
    (tlsSession : IO.Ref (Option _root_.Http2.Tls.ServerSession))
    (retained : Option Unit) : Async Unit := do
  let finalizing ← Std.CancellationToken.new
  let writerWatchTask ← IO.mkRef (none : Option (AsyncTask Bool))
  let keepaliveTask ← IO.mkRef (none : Option (Task (Except IO.Error Unit)))
  let runError? ← try
      let some () := retained | throw (IO.userError "connection task owner gate was dropped")
      installDeadlineScheduler stateMutex
      if config.noDelay then
        client.noDelay
      let (session, handshakeLeftover) ← Grpc.Tls.ServerConfig.establish client
        (freshTlsServerConfig tlsConfig) config.readSize tlsConfig.handshakeTimeoutMs
        stopToken server.shutdownToken config.writerLimits
      -- Even a rejected ALPN now owns a record writer that must be retired.
      tlsSession.set (some session)
      unless (← session.alpnSelected) == some "h2" do
        throw (IO.userError "gRPC TLS peer did not negotiate the h2 ALPN protocol")
      writerWatchTask.set (some (← Std.Async.Async.toIO
        (watchTlsWriterFailure session stateMutex stopToken finalizing closeCause)))
      sendInitialSettings stateMutex (tlsServerSend session stateMutex)
      keepaliveTask.set (← spawnKeepalive config (tlsServerSend session stateMutex)
        stateMutex stopToken closeCause)
      -- A fast client's HTTP/2 preface can ride in the same transport chunk as
      -- its TLS Finished; those bytes were decrypted during the handshake and
      -- must reach the connection before the first socket read.
      let continue? ←
        if handshakeLeftover.isEmpty then
          pure true
        else
          serveTlsInboundPlaintext registry session stateMutex closeCause handshakeLeftover
      if continue? then
        serveTlsClientLoop registry config session stateMutex stopToken closeCause
      pure none
    catch err =>
      -- Shutdown may interrupt a handshake before the drain loop records its cause.
      if let some session ← tlsSession.get then
        reportTlsCloseCause session closeCause (.transportError (toString err))
      else if ← (server.shutdownToken.getD stopToken).isCancelled then
        reportCloseCause closeCause .serverShutdown
      else
        reportCloseCause closeCause (.transportError (toString err))
      pure (some err)
  finishManagedTlsClient server id client (← tlsSession.get) stateMutex stopToken finalizing
    connection? closeCause (← writerWatchTask.get) (← keepaliveTask.get)
  match runError? with
  | none => pure ()
  | some err => throw err

private def spawnManagedTlsClient (server : Server) (registry : Registry)
    (tlsConfig : TlsConfig) (client : TCP.Socket.Client)
    (shutdownToken : Std.CancellationToken) : Async Unit := do
  let id ← nextActiveConnectionId server
  let stateMutex ← newConnectionStateMutex registry server.config
    (Connection.initialState server.config.maxConcurrentStreams server.config.maxHeaderListSize)
  let stopToken ← Std.CancellationToken.new
  let closeCause ← IO.mkRef (none : Option CloseCause)
  let tlsSession ← IO.mkRef (none : Option _root_.Http2.Tls.ServerSession)
  -- Registered before the handshake runs, so `shutdown`/`wait` can see and drain a
  -- connection that is still negotiating TLS. Before the HTTP/2 preface,
  -- drain wakes the owner without writing any protocol frames.
  let connection? ← registerActiveConnection server id client stateMutex stopToken closeCause
    none tlsSession
  let (retained, task) ← gatedTask <|
    serveManagedTlsClient server registry server.config tlsConfig id client stateMutex
      stopToken connection? closeCause tlsSession
  retainConnectionTask server (.mk (← RetainedTask.new task) id)
  retained.resolve ()
  if ← shutdownToken.isCancelled then
    if let some connection := connection? then signalConnectionShutdown connection
  pruneFinishedConnectionTasks server

private partial def acceptTlsLoop (server : Server) (registry : Registry)
    (tlsConfig : TlsConfig) (token : Std.CancellationToken) : Std.Async.Async Unit := do
  match ← nextAcceptLoopEvent server token with
  | AcceptLoopEvent.shutdown => pure ()
  | AcceptLoopEvent.accepted client =>
      spawnManagedTlsClient server registry tlsConfig client token
      acceptTlsLoop server registry tlsConfig token

private def startTlsListener (server : Server) (registry : Registry) (tlsConfig : TlsConfig) :
    IO Server := do
  let token ← Std.CancellationToken.new
  let activeConnections ← Std.Mutex.new #[]
  let connectionTasks ← Std.Mutex.new #[]
  let nextConnectionId ← IO.mkRef 0
  let closedConnections ← Std.Mutex.new #[]
  let server := {
    server with
    shutdownToken := some token,
    activeConnections := some activeConnections,
    connectionTasks := some connectionTasks,
    nextConnectionId := some nextConnectionId,
    closedConnections := some closedConnections
  }
  let task ← Std.Async.Async.toIO (acceptTlsLoop server registry tlsConfig token)
  pure { server with acceptTask := some (← RetainedTask.new task) }

/-- Bind, then accept connections and serve gRPC over TLS 1.3 on each. -/
def serveTls (registry : Registry) (tlsConfig : TlsConfig) (config : Config := {}) : IO Server := do
  unless tlsConfig.alpnProtocols.contains "h2" do
    throw (IO.userError "gRPC TLS server ALPN policy must include h2")
  Grpc.Tls.ServerConfig.validateIdentity tlsConfig.certificateChain tlsConfig.signingKey
    tlsConfig.identity?
  validateRegistryLimits registry
  startTlsListener (← bind config) registry tlsConfig

/-- Stop accepting and begin graceful drain without blocking a worker. -/
def shutdownAsync (server : Server) : Async Unit := do
  match server.shutdownToken with
  | none => signalActiveConnectionsShutdown server
  | some token => do
      let elected ← _root_.Http2.CancellationToken.cancel token
        (reason := Std.CancellationReason.shutdown)
      if elected then
        signalActiveConnectionsShutdown server
      else
        pure ()

def shutdown (server : Server) : IO Unit :=
  (shutdownAsync server).block

private def forceStopActiveConnections (server : Server) : IO Unit := do
  let connections ← activeConnectionSnapshot server
  for connection in connections do
    reportCloseCause connection.closeCause CloseCause.serverShutdown
    Connection.signalCancelActiveShared connection.stateMutex .shutdown
    discard <| _root_.Http2.CancellationToken.cancel connection.stopToken
      (reason := Std.CancellationReason.shutdown)

private def waitAcceptUntil (server : Server) (deadline : Option MonoInstantNs) :
    Async Bool :=
  match server.acceptTask with
  | none => pure true
  | some owner => owner.waitUntil deadline

/-- A live serving process can wait indefinitely for shutdown or accept
failure. After shutdown, one absolute grace budget covers both publication
and drain. A separate finite bound covers forced cleanup of all exact
owners. Never cancel the task retaining nested application handles. -/
def waitAsync (server : Server) (drainTimeoutMs : Option Nat := some 30000) :
    Async Unit := do
  if let some owner := server.acceptTask then
    match server.shutdownToken with
    | none => discard <| owner.waitUntil none
    | some token =>
      unless ← token.isCancelled do
        Selectable.one #[
          .case owner.selector pure,
          .case (Grpc.Internal.safeTokenSelector token) pure ]
  let grace ← deadlineAfterMs drainTimeoutMs
  let published ← waitAcceptUntil server grace
  let drained ← if published then do
      -- An accept may have raced shutdown. Joining the accept loop closes
      -- publication before the final snapshot and drain observation.
      signalActiveConnectionsShutdown server
      server.activeChanged.waitUntil
        (do return (← activeConnectionSnapshot server).isEmpty) grace
    else pure false
  let cleanup ← deadlineAfterMs (some ownerCleanupTimeoutMs)
  unless drained do forceStopActiveConnections server
  let acceptFinished ← if published then pure true else waitAcceptUntil server cleanup
  -- Force any final connection published while we were joining acceptance.
  unless published do forceStopActiveConnections server
  let ownersFinished ← waitConnectionTasksUntil server cleanup
  unless acceptFinished do
    throw (IO.userError "server accept owner did not stop within its shutdown bound")
  unless ownersFinished && (← activeConnectionSnapshot server).isEmpty do
    throw (IO.userError "server connection owner did not retire within its shutdown bound")
  if let some owner := server.acceptTask then
    if let .error err ← Async.ofTask owner.task then throw err

/-- Synchronous serving boundary. Pass none for an unbounded grace period. -/
def wait (server : Server) (drainTimeoutMs : Option Nat := some 30000) : IO Unit :=
  (waitAsync server drainTimeoutMs).block

def isShutdown (server : Server) : IO Bool := do
  match server.shutdownToken with
  | none => pure false
  | some token => token.isCancelled

/-- Non-blocking view of the accept loop: `some err` once it has died.  `wait` reports
the same failure by throwing it, but only after the server has been shut down; a dead
accept loop otherwise presents to clients as connections that hang unaccepted, so a
serving process can poll this and fail instead. -/
def acceptFailure? (server : Server) : IO (Option IO.Error) := do
  match server.acceptTask with
  | none => pure none
  | some owner =>
      if ← IO.hasFinished owner.task then
        match owner.task.get with
        | .ok () => pure none
        | .error err => pure (some err)
      else
        pure none

/-- Whether the server is still accepting: bound, not shut down, and with a live
accept loop.  Throws the accept loop's error if it died. -/
def checkAccepting (server : Server) : IO Bool := do
  match ← acceptFailure? server with
  | some err => throw err
  | none => pure !(← isShutdown server)

end Server
end Http2
end Grpc
