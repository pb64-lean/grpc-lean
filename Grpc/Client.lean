module

public import Std.Async.TCP
public import Std.Async.Timer
public import Std.Sync.CancellationToken
public import Std.Sync.Notify
public import Std.Sync.Channel

public import Http2.CancellationToken
public import Http2.Client
public import Http2.Connection
public import Http2.Tls.Session
import all Http2.WriterBudget
public import Grpc.Cancellation
import Grpc.Internal.Async
public import Grpc.Protocol

public section

/-! # gRPC client

A gRPC-over-HTTP/2 client on `Std.Async.TCP` supporting unary, server-streaming,
client-streaming, and bidirectional RPCs, with concurrent calls multiplexed over
one connection.

Architecture: a background reader task owns the socket's receive side, decodes
frames, and demultiplexes them into per-stream `CallRecord`s guarded by the
connection mutex; a background writer task owns the send side, draining an
outbound channel, so socket writes never happen under the mutex.

The call API (`start` / `Call.send` / `Call.recv?` / `Call.closeSend` /
`Call.finish` / `Call.cancel` and the `call` / `serverStreaming` / `callRaw`
wrappers) uses `Async`. Waiters for capacity and send-window credit observe
a connection-wide `Std.Notify`. Receivers and finishers use per-stream
promises so an unrelated frame need not resume every RPC on the connection.
Connection setup, rollback and retirement are cooperative
in `connectAsync`, `connectTlsAsync` and `close`. The synchronous `connect` and
`connectTls` wrappers are available at an `IO` boundary.

Flow control is handled in both directions: sends wait for server window credit,
and received data is credited back at the stream level only as the application
consumes messages (the connection level is credited on arrival), bounding
unconsumed buffering per stream to one stream window.

gzip: requests advertise `grpc-accept-encoding: identity,gzip` and compressed
response messages are transparently inflated; request messages are sent
uncompressed.
-/

namespace Grpc
namespace Client

private def ofHttp2 {α} (result : Except _root_.Http2.Error α) : Except Status α :=
  match result with
  | .ok value => .ok value
  | .error error => .error (Status.ofHttp2Error error)

open Std
open Std.Net
open Std.Async

/-- Conservative default cap for one encoded request or decoded response message. -/
def defaultMaxMessageSize : Nat := Message.defaultMaxDecompressedSize

structure Config where
  address : SocketAddress := .v4 {
    addr := IPv4Addr.ofParts 127 0 0 1,
    port := 50051
  }
  authority : String := "localhost"
  /-- Override the transport default (`http` for plaintext, `https` for TLS). -/
  scheme : Option String := none
  readSize : UInt64 := 16384
  writerLimits : _root_.Http2.WriterLimits := {}
  /-- Maximum uncompressed bytes accepted by one `Call.send`. -/
  maxSendMessageSize : Nat := defaultMaxMessageSize
  /--
  Maximum bytes accepted for one response message, both on the wire and after
  decompression. The length prefix is rejected before its payload is buffered.
  The stream receive window also bounds the aggregate normalized response bytes
  retained while the application has not yet consumed them.
  -/
  maxReceiveMessageSize : Nat := defaultMaxMessageSize
  deriving Inhabited

structure CallOptions where
  metadata : _root_.Http2.Headers := _root_.Http2.Headers.empty
  /-- Local relative budget, e.g. "5S" or "250m", starting at invocation. -/
  timeout : Option String := none
  scope : CallScope := {}

namespace CallOptions

/-- Set the call's deadline from a `Timeout`, rather than a raw header value. -/
def withTimeout (options : CallOptions) (timeout : Timeout) : CallOptions :=
  { options with timeout := some timeout.render }

/-- Inherit the inbound signal and narrow any existing absolute bound.
Keep only explicitly supplied outbound metadata and the local relative budget.
No time is rendered or consumed here. -/
def propagating (options : CallOptions) (context : RequestContext) : CallOptions :=
  { options with scope := context.downstream.narrowDeadline options.scope.deadline }

private def invocationScope (options : CallOptions) : IO (Except Status CallScope) := do
  let some raw := options.timeout | return .ok options.scope
  let startedAt ← MonoInstantNs.now
  let some timeout := Timeout.parse? raw
    | return .error (Status.invalidArgument "invalid grpc-timeout")
  return .ok (options.scope.narrowDeadline (some (startedAt.add ⟨timeout.toNanoseconds⟩)))

end CallOptions

structure CallResult where
  headers : _root_.Http2.Headers := _root_.Http2.Headers.empty
  trailers : _root_.Http2.Headers := _root_.Http2.Headers.empty
  messages : Array ByteArray := #[]
  status : Status := Status.ok

private structure OutboundTicket where
  completion : IO.Promise (Except IO.Error Unit)
  id : Option Nat := none

/-- Only raw scoped calls own this monitor. An early OK is provisional
until its last FIFO request ticket settles, so notification can transfer
that ticket without making the reader wait for the writer. -/
private structure CallMonitor where
  terminal : Grpc.Internal.OneShot (Option OutboundTicket)
  task : AsyncTask Unit

private def CallMonitor.join (monitor : CallMonitor) : Async Unit := do
  if ← IO.hasFinished monitor.task then
    Async.ofExcept monitor.task.get
  else
    Async.ofAsyncTask monitor.task

private def retireMonitor (monitor? : Option CallMonitor) : Async Unit := do
  let some monitor := monitor? | return
  discard <| monitor.terminal.resolve none
  monitor.join

/-- Per-stream state shared by the reader and call handles under the
connection mutex. -/
structure CallRecord where
  streamId : Nat
  decode : Message.DecodeState := {}
  /-- Enforced in the reader even while the sender is waiting on credit.
  Consuming a message never restores the unary response allowance. -/
  remainingResponses : Option Nat := none
  /-- Decoded (and decompressed) inbound messages awaiting `recv?`. -/
  inbound : Array ByteArray := #[]
  /-- Wire size of each inbound message; the stream WINDOW_UPDATE for a
  message is sent when `recv?` consumes it. -/
  pendingRecvCredits : Array Nat := #[]
  /-- Normalized identity-framed bytes retained by each queued response. This
  is parallel to `inbound` and lets consumption release the decoded-memory
  budget independently of the compressed wire credit. -/
  pendingRecvDecodedBytes : Array Nat := #[]
  /-- Total normalized identity-framed bytes currently retained in `inbound`. -/
  retainedDecodedBytes : Nat := 0
  headers : _root_.Http2.Headers := _root_.Http2.Headers.empty
  seenHeaders : Bool := false
  responseGzip : Bool := false
  trailers : Option _root_.Http2.Headers := none
  failure : Option Status := none
  /-- Installed only by a committed raw scope cancellation. The certified
  failure sentinel remains available to the unary owner. -/
  localCancellationReason : Option Grpc.CancellationReason := none
  private monitor : Option CallMonitor := none
  /-- Shared by this stream's blocked receivers. Replace only after the last
  wake. A stale reader snapshot cannot resolve a later subscription. -/
  private responseReady : Option (IO.Promise Unit) := none
  /-- A finisher waiting on a streaming call needs only the terminal event,
  even when there are unconsumed messages in the queue. -/
  private terminalReady : Option (IO.Promise Unit) := none
  /-- The single FIFO writer stops at its first error, so the last request
  ticket covers all earlier HEADERS and DATA, including across chunks. -/
  private requestWrite : Except Status OutboundTicket :=
    .error (Status.internal "missing request write acknowledgement")

def CallRecord.effectiveFailure? (record : CallRecord) : Option Status :=
  match record.localCancellationReason with
  | some reason => some reason.toStatus
  | none => record.failure

private def retainedDecodedResponseLimit (maxReceiveMessageSize : Nat) : Nat :=
  maxReceiveMessageSize + Message.prefixLength + 65536

private def clientInitialStreamWindow (config : Config) : Nat :=
  retainedDecodedResponseLimit config.maxReceiveMessageSize

private def clientSettings (config : Config) : _root_.Http2.Connection.Settings := {
  enablePush := false
  initialWindowSize := clientInitialStreamWindow config
}

structure ConnState where
  /-- Generic RFC 9113 framing, HPACK, settings, stream, and flow-control state. -/
  protocol : _root_.Http2.Connection.State
  /-- Set when the connection is unusable; new and pending calls fail with it. -/
  dead : Option Status := none
  calls : Array CallRecord := #[]
  deriving Inhabited

private structure BackgroundTasks where
  writer : Option (AsyncTask Unit) := none
  reader : Option (AsyncTask Unit) := none

/-- One FIFO item owned by the connection writer. -/
structure OutboundWrite where
  bytes : ByteArray
  private completion : Option Nat := none

structure Connection where
  socket : TCP.Socket.Client
  config : Config
  state : Std.Mutex ConnState
  /-- Outbound frame bytes, drained by a single writer task so socket writes never
  happen while the state mutex is held (avoids stalling the reader and app calls
  behind a blocked write). Preserves frame order via FIFO with one consumer. -/
  outbound : Std.CloseableChannel OutboundWrite
  writerBudget : _root_.Http2.WriterBudget
  private completions : _root_.Http2.WriterCompletions
  /-- Changes to connection capacity and request flow control wake senders
  and callers waiting for a slot. Response waiters are stream-local. -/
  wakeup : Std.Notify
  /-- Cancelled by `close` to stop the background reader task's blocked `recv?`. -/
  stopToken : Std.CancellationToken
  /-- First failure across queue admission, socket writes and TLS records.
  The reader owns the terminal transition and transport retirement. -/
  writerFailure : IO.Ref (Option IO.Error)
  /-- Serializes outer budget admission with all first-error publishers. -/
  private writerAdmission : Std.Mutex Unit
  /-- Sticky wakeup for a plaintext or outer TLS writer failure.  Keeping this
  distinct from `stopToken` preserves the transport error as the close cause. -/
  writerFailureToken : Std.CancellationToken
  /--
  Exact background task handles. Construction publishes a `Connection` only
  after both handles have been installed; `close` awaits each up to its bounded
  drain deadline and cancels a task that cannot finish because the peer is stuck.
  -/
  private background : IO.Ref BackgroundTasks
  /-- Elects the one owner permitted to retire background tasks and the
  underlying transport. Concurrent and repeated close calls only wait. -/
  private closeClaimed : Std.Mutex Bool
  /-- Resolved exactly once after the elected close owner finishes transport
  retirement, so every competing close observes the same completion point. -/
  private closed : IO.Promise Unit
  /-- When present, the connection runs over TLS: outbound bytes are sealed and
  inbound raw bytes are decrypted through this session. `none` is plaintext. -/
  tls : Option _root_.Http2.Tls.ClientSession := none

/-- Non-blocking lifecycle diagnostic: `true` once both exact background owners
have terminated (or before either was installed).  This exposes no task handle
and is useful for asserting that transport failure did not leave a hidden reader. -/
def backgroundTasksFinished (connection : Connection) : IO Bool := do
  let background ← connection.background.get
  let writerFinished ← match background.writer with
    | none => pure true
    | some writer => IO.hasFinished writer
  let readerFinished ← match background.reader with
    | none => pure true
    | some reader => IO.hasFinished reader
  pure (writerFinished && readerFinished)

/-- Handle for one RPC on a `Connection`. -/
structure Call where
  connection : Connection
  streamId : Nat

private def ofStatus (result : Except Status α) : IO α :=
  match result with
  | .ok value => pure value
  | .error status => throw (IO.userError status.messageD)

/-- Under writerAdmission, import a TLS failure even if its selector and
the waiting writer have not yet resumed. -/
private def writerFailureLocked? (connection : Connection) : IO (Option IO.Error) := do
  if let some first ← connection.writerFailure.get then return some first
  if let some session := connection.tls then
    if let some error ← session.writerFailure? then
      connection.writerFailure.set (some error)
      return some error
  return none

private def writerFailure? (connection : Connection) : IO (Option IO.Error) :=
  connection.writerAdmission.atomically do writerFailureLocked? connection

/-- Inline WriterBudget.reserve so the rejection count cannot become visible
before its cause is decided. TLS can fail while we wait for the budget. Its
writerFailure? reads under the TLS publication mutex, giving us one ordering
point while both outer locks are held. -/
private def reserveWriterBytes (connection : Connection) (size : Nat) : IO (Except IO.Error Unit) :=
  connection.writerAdmission.atomically do
    if let some first ← writerFailureLocked? connection then return .error first
    let budget := connection.writerBudget
    budget.state.atomically do
      let stats ← get
      let bytes := stats.bytes + size
      let items := stats.items + 1
      if stats.closed || items > budget.limits.maxItems || bytes > budget.limits.maxBytes then
        let first ← writerFailureLocked? connection
        let error := first.getD (IO.userError "gRPC writer queue capacity exceeded")
        connection.writerFailure.set (some error)
        set { stats with rejected := stats.rejected + 1 }
        return .error error
      set { stats with
        bytes, items
        peakBytes := max stats.peakBytes bytes
        peakItems := max stats.peakItems items }
      return .ok ()

private def poisonWriter (connection : Connection) (error : IO.Error) : IO IO.Error := do
  let error ← connection.writerAdmission.atomically do
    if let some first ← writerFailureLocked? connection then return first
    connection.writerFailure.set (some error)
    pure error
  -- Release writerAdmission before waking any waiters.
  connection.writerBudget.close
  connection.completions.fail error
  discard <| connection.outbound.close.toBaseIO
  for _ in [:connection.config.writerLimits.maxItems] do
    let some request ← connection.outbound.tryRecv | break
    connection.writerBudget.release request.bytes.size
  discard <| _root_.Http2.CancellationToken.cancel connection.writerFailureToken
    (reason := .shutdown)
  return error

/-- Bounded non-blocking enqueue. Capacity exhaustion is connection-fatal:
protocol/HPACK state may already have advanced, so silently dropping is unsafe. -/
private def enqueueBytes (connection : Connection) (bytes : ByteArray) : IO Unit := do
  unless bytes.isEmpty do
    match ← reserveWriterBytes connection bytes.size with
    | .error error => discard <| poisonWriter connection error
    | .ok () =>
      unless ← connection.outbound.trySend { bytes } do
        connection.writerBudget.release bytes.size
        discard <| poisonWriter connection (IO.userError "gRPC connection writer is closed")

private def enqueueFrames (connection : Connection)
    (frames : Array _root_.Http2.Frame) : IO Unit := do
  unless frames.isEmpty do
    match ofHttp2 <| _root_.Http2.Frame.encodeBatch frames with
    | .ok bytes => enqueueBytes connection bytes
    | .error _ => pure ()

/-- Enqueue bytes in FIFO order and return the exact writer completion ticket.
The budget is charged before nonblocking admission. The ticket resolves
after the plaintext socket write or inner TLS record write. -/
private def enqueueBytesAcknowledged (connection : Connection) (bytes : ByteArray) :
    IO (Except Status OutboundTicket) := do
  let completion : IO.Promise (Except IO.Error Unit) ← IO.Promise.new
  if bytes.isEmpty then
    completion.resolve (.ok ())
    pure (.ok { completion := completion })
  else
    if let .error error ← reserveWriterBytes connection bytes.size then
      discard <| poisonWriter connection error
      return .error (Status.ofIOError error)
    let id ← match ← connection.completions.register completion with
      | .ok id => pure id
      | .error error =>
        connection.writerBudget.release bytes.size
        return .error (Status.ofIOError error)
    if ← connection.outbound.trySend { bytes, completion := some id } then
      return .ok { completion, id := some id }
    connection.writerBudget.release bytes.size
    let error ← poisonWriter connection (IO.userError "connection writer is closed")
    return .error (Status.ofIOError error)

private def awaitOutboundTicket (ticket : OutboundTicket) : Async (Except Status Unit) := do
  let result := ticket.completion.result?
  let completed ← if ← IO.hasFinished result then pure result.get else Async.ofTask result
  match completed with
  | some (.ok ()) => pure (.ok ())
  | some (.error error) => pure (.error (Status.ofIOError error))
  | none => pure (.error (Status.error .unavailable
      "connection writer dropped a send acknowledgement"))

/-- A later FIFO ticket covers earlier writes. Retire an obsolete or cancelled
ACK without releasing the bytes, which still belong to the writer. A racing
writer settlement of the same ID is harmless. -/
private def retireRequestWrite (connection : Connection) (record : CallRecord) : BaseIO Unit := do
  let .ok ticket := record.requestWrite | return
  let some id := ticket.id | return
  unless ← ticket.completion.isResolved do
    connection.completions.settle id (.error (IO.userError "request acknowledgement retired"))

/-- Detach the queue before resolving it. The winning admission selector can
synchronously unregister itself, which takes the same non-recursive lock. -/
private def wake (connection : Connection) : BaseIO Unit := do
  let consumers ← connection.wakeup.state.atomically do
    let state ← get
    set { state with consumers := ∅ }
    pure state.consumers
  for consumer in consumers.toArray do
    discard <| consumer.resolve ()

/-- Suspend (cooperatively, freeing the worker) until the next `wake`, tolerating a
dropped notification. Unlike `AsyncTask.block`, awaiting the task inside `Async` yields
the worker back to the pool, so thousands of calls can wait concurrently without a
thread each. -/
private def awaitWaiter (waiter : AsyncTask Unit) : Async Unit := do
  try
    Async.ofAsyncTask waiter
  catch _ =>
    pure ()

private def findCall? (calls : Array CallRecord) (streamId : Nat) : Option CallRecord :=
  calls.find? (fun call => call.streamId == streamId)

private def replaceCall (calls : Array CallRecord) (call : CallRecord) : Array CallRecord :=
  (calls.filter (fun existing => existing.streamId != call.streamId)).push call

private def removeCall (calls : Array CallRecord) (streamId : Nat) : Array CallRecord :=
  calls.filter (fun call => call.streamId != streamId)

/-- Test readiness and subscribe under the same connection lock. Waiters
for the same event share one promise. Only the pure unit conversion runs
on the notifying thread. -/
private def responseWaiter (state : ConnState) (record : CallRecord)
    (terminalOnly := false) : Std.AtomicT ConnState IO (AsyncTask Unit) := do
  let fresh : Std.AtomicT ConnState IO (IO.Promise Unit) := do
    let event ← IO.Promise.new
    let updated := if terminalOnly then { record with terminalReady := some event }
      else { record with responseReady := some event }
    set { state with calls := replaceCall state.calls updated }
    pure event
  let current := if terminalOnly then record.terminalReady else record.responseReady
  let event ← match current with
    | some event => if ← event.isResolved then fresh else pure event
    | none => fresh
  return event.result?.map (sync := true) fun _ => .ok ()

private def CallRecord.wakeResponse (record : CallRecord) : BaseIO Unit := do
  let terminal := record.failure.isSome || record.trailers.isSome
  if terminal then
    if let some event := record.terminalReady then event.resolve ()
  if terminal || !record.inbound.isEmpty then
    if let some event := record.responseReady then event.resolve ()

/-- Called after releasing the state lock, before joining any scope monitors. -/
private def wakeResponses (calls : Array CallRecord) : BaseIO Unit := do
  for record in calls do record.wakeResponse

private def peerStreamCapacityAvailable (state : ConnState) : Bool :=
  match state.protocol.peerSettings.maxConcurrentStreams with
  | none => true
  | some limit =>
      let active := state.protocol.streams.foldl (init := 0) fun count stream =>
        if state.protocol.role.isLocalStreamId stream.id && stream.phase != .closed then
          count + 1
        else
          count
      active < limit

private def failCallRecord (status : Status) (call : CallRecord) : CallRecord :=
  if call.failure.isSome || call.trailers.isSome then
    call
  else
    { call with failure := some status }

/-- Mark the connection dead (keeping the first cause) and fail every call
that has not already reached a terminal state. -/
private def failStateLocked (state : ConnState) (status : Status) : ConnState :=
  {
    state with
    dead := some (state.dead.getD status),
    calls := state.calls.map (failCallRecord status)
  }

namespace Call

private def okTrailers (record : CallRecord) : Bool :=
  record.trailers.any fun trailers => (Headers.statusFromTrailers trailers).toOption.any Status.isOk

/-- Observe the latest request ticket under the call lock. -/
private def pendingWrite? (record : CallRecord) : BaseIO (Option OutboundTicket) := do
  let .ok ticket := record.requestWrite | return none
  if ← ticket.completion.isResolved then return none
  return some ticket

private def pendingOkWrite? (record : CallRecord) : BaseIO (Option OutboundTicket) := do
  let some ticket ← pendingWrite? record | return none
  return if okTrailers record then some ticket else none

/-- The local-cancellation transition is available only before either a
failure or peer trailers have committed. Used under the connection mutex. -/
def cancelRecord? (record : CallRecord) : Option CallRecord :=
  if record.failure.isSome || record.trailers.isSome then none
  else some { record with failure := some (Status.cancelled "call cancelled locally") }

theorem cancelRecord?_committed {record next : CallRecord}
    (committed : cancelRecord? record = some next) :
    record.failure = none ∧ record.trailers = none ∧
      next.streamId = record.streamId ∧
      next.failure = some (Status.cancelled "call cancelled locally") := by
  unfold cancelRecord? at committed
  split at committed
  · contradiction
  · rename_i active
    have active : record.failure = none ∧ record.trailers = none := by
      cases hf : record.failure <;> cases ht : record.trailers <;> simp_all
    cases Option.some.inj committed
    exact ⟨active.1, active.2, rfl, rfl⟩

/-- The complete locked transition, given the pending-write observation.
Only a successfully parsed OK can be provisional. -/
def cancelActiveRecord? (record : CallRecord) (includePendingOk writePending : Bool) :
    Option CallRecord :=
  if includePendingOk && writePending && okTrailers record then
    cancelRecord? { record with trailers := none }
  else cancelRecord? record

/-- Failure, malformed trailers, peer rejection and settled OK all preclude
local cancellation, even before clearing any provisional trailers. -/
theorem cancelActiveRecord?_committed {record next : CallRecord}
    {includePendingOk writePending : Bool}
    (committed : cancelActiveRecord? record includePendingOk writePending = some next) :
    record.failure = none ∧
      (record.trailers = none ∨
        (includePendingOk = true ∧ writePending = true ∧
         ∃ trailers status, record.trailers = some trailers ∧
           Headers.statusFromTrailers trailers = .ok status ∧ status.isOk = true)) ∧
      next.streamId = record.streamId ∧
      next.failure = some (Status.cancelled "call cancelled locally") := by
  unfold cancelActiveRecord? at committed
  split at committed
  · rename_i provisional
    obtain ⟨hf, _, hid, hc⟩ := cancelRecord?_committed committed
    simp only [Bool.and_eq_true] at provisional
    refine ⟨hf, Or.inr ⟨provisional.1.1, provisional.1.2, ?_⟩, hid, hc⟩
    have ok := provisional.2
    unfold okTrailers at ok
    cases ht : record.trailers with
    | none => simp [ht] at ok
    | some trailers =>
      cases hs : Headers.statusFromTrailers trailers with
      | error _ => simp [ht, hs, Except.toOption] at ok
      | ok status =>
        exact ⟨trailers, status, rfl, hs, by simpa [ht, hs, Except.toOption] using ok⟩
  · obtain ⟨hf, ht, hid, hc⟩ := cancelRecord?_committed committed
    exact ⟨hf, Or.inl ht, hid, hc⟩

end Call

/-- Notify outside the connection mutex. Neither an unused incremental
handle nor an application slow to call finish keeps a parent waiter alive.
A pending OK stays cancellable until the writer settles the exact ACK. -/
private def signalTerminal (record : CallRecord) : BaseIO (Option CallMonitor) := do
  let some monitor := record.monitor | return none
  unless record.failure.isSome || record.trailers.isSome do return none
  if let some ticket ← Call.pendingOkWrite? record then
    discard <| monitor.terminal.resolve (some ticket)
    return none
  discard <| monitor.terminal.resolve none
  return some monitor

private def notifyTerminal (record : CallRecord) : Async Unit := do
  if let some monitor ← signalTerminal record then monitor.join

/-- Disarm all completed calls before awaiting any monitor. Otherwise a
batch of trailers serializes unrelated calls on the reader task. -/
private def notifyTerminals (calls : Array CallRecord) : Async Unit := do
  let mut retired := #[]
  for record in calls do
    if let some monitor ← signalTerminal record then retired := retired.push monitor
  for monitor in retired do monitor.join

private def failConnection (connection : Connection) (status : Status) : Async Unit := do
  let calls ← connection.state.atomically do
    modify fun state => failStateLocked state status
    return (← get).calls
  wake connection
  wakeResponses calls
  notifyTerminals calls

private def requestMetadata (connection : Connection) (path : String)
    (options : CallOptions) : _root_.Http2.Headers :=
  let base := _root_.Http2.Headers.empty
    |>.insert ":method" "POST"
    |>.insert ":scheme" (connection.config.scheme.getD (if connection.tls.isSome then "https" else "http"))
    |>.insert ":path" path
    |>.insert ":authority" connection.config.authority
    |>.insert "te" "trailers"
    |>.insert "content-type" "application/grpc"
    |>.insert "grpc-accept-encoding" Headers.acceptedEncodings
  let base := match options.timeout with
    | none => base
    | some timeout => base.insert "grpc-timeout" timeout
  base.append options.metadata

private def responseGzipOf (metadata : _root_.Http2.Headers) : Bool :=
  metadata.get? "grpc-encoding" == some Headers.gzipEncoding

/-- Decode DATA payload into gRPC messages, recording both each message's wire
size and its normalized retained size. The cumulative decoded queue uses the
same finite bound as the advertised stream receive window, so compression can
never turn bounded peer credit into unbounded client memory. -/
private def processCallData
    (maxReceiveMessageSize : Nat) (call : CallRecord) (payload : ByteArray) :
    Except Status CallRecord := do
  let decoded ← Message.decodeChunkWithLimit (some maxReceiveMessageSize)
    { buffered := call.decode.buffered } payload
  let limit := retainedDecodedResponseLimit maxReceiveMessageSize
  let mut inbound := call.inbound
  let mut pendingRecvCredits := call.pendingRecvCredits
  let mut pendingRecvDecodedBytes := call.pendingRecvDecodedBytes
  let mut retainedDecodedBytes := call.retainedDecodedBytes
  let mut remainingResponses := call.remainingResponses
  for encoded in decoded.messages do
    if let some remaining := remainingResponses then
      if remaining == 0 then
        throw (Status.internal "expected exactly one response message, got 2")
      remainingResponses := some (remaining - 1)
    let wireCredit := Message.prefixLength + encoded.data.size
    let message ← Message.decompress call.responseGzip maxReceiveMessageSize encoded
    let decodedBytes := Message.prefixLength + message.data.size
    if retainedDecodedBytes + decodedBytes > limit then
      throw (Status.resourceExhausted
        s!"gRPC response queue exceeds retained decoded-byte limit {limit}")
    inbound := inbound.push message.data
    pendingRecvCredits := pendingRecvCredits.push wireCredit
    pendingRecvDecodedBytes := pendingRecvDecodedBytes.push decodedBytes
    retainedDecodedBytes := retainedDecodedBytes + decodedBytes
  pure {
    call with
    decode := { buffered := decoded.buffered },
    remainingResponses,
    inbound := inbound,
    pendingRecvCredits := pendingRecvCredits,
    pendingRecvDecodedBytes := pendingRecvDecodedBytes,
    retainedDecodedBytes := retainedDecodedBytes
  }

private structure PoppedInboundMessage where
  data : ByteArray
  wireCredit : Nat
  call : CallRecord

/-- Remove one queued response and release exactly its decoded-memory budget. -/
private def popInboundMessage? (call : CallRecord) : Option PoppedInboundMessage := do
  let data ← call.inbound[0]?
  let wireCredit := call.pendingRecvCredits[0]?.getD 0
  let decodedBytes := call.pendingRecvDecodedBytes[0]?.getD
    (Message.prefixLength + data.size)
  pure {
    data := data
    wireCredit := wireCredit
    call := {
      call with
      inbound := call.inbound.extract 1 call.inbound.size,
      pendingRecvCredits :=
        call.pendingRecvCredits.extract 1 call.pendingRecvCredits.size,
      pendingRecvDecodedBytes :=
        call.pendingRecvDecodedBytes.extract 1 call.pendingRecvDecodedBytes.size,
      retainedDecodedBytes := call.retainedDecodedBytes - decodedBytes
    }
  }

private def responseDataFailureResetCode (status : Status) : _root_.Http2.ErrorCode :=
  if status.code == .resourceExhausted then .enhanceYourCalm else .cancel

private def rstStatus (code : _root_.Http2.ErrorCode) : Status :=
  match code with
  | .cancel => Status.cancelled "stream cancelled by server"
  | .refusedStream => Status.error .unavailable "stream refused by server"
  | .enhanceYourCalm => Status.resourceExhausted "server requested backoff"
  | code => Status.internal s!"stream reset by server (HTTP/2 error {code.toNat})"

private def informationalResponse (headers : _root_.Http2.Headers) : Bool :=
  match (headers.get? ":status").bind String.toNat? with
  | some status => status < 200
  | none => false

private def resetProtocolStream (state : ConnState) (streamId : Nat)
    (code : _root_.Http2.ErrorCode) : Except Status (ConnState × Array _root_.Http2.Frame) := do
  -- HTTP/2 commits the whole chunk first. Later trailers may already have
  -- closed the stream and pruned its record before we handle a DATA error.
  unless (_root_.Http2.Connection.stream? state.protocol streamId).any (·.phase != .closed) do
    return (state, #[])
  let (protocol, reset?) ← ofHttp2 <|
    _root_.Http2.Connection.resetStream state.protocol streamId code
  pure ({ state with protocol }, reset?.toArray)

/-- Release the peer's stream slot even when an early OK still needs an ACK. -/
private def closeRequestLocked (connection : Connection) (state : ConnState)
    (streamId : Nat) : IO ConnState := do
  if state.dead.isSome then return state
  let .ok (state, frames) := resetProtocolStream state streamId .cancel | return state
  enqueueFrames connection frames
  pure state

private def retireCallLocked (connection : Connection) (state : ConnState)
    (record : CallRecord) : IO ConnState := do
  retireRequestWrite connection record
  closeRequestLocked connection { state with calls := removeCall state.calls record.streamId }
    record.streamId

private def handleHeadersEvent (state : ConnState) (streamId : Nat)
    (headers : _root_.Http2.Headers) (endStream trailers : Bool) : ConnState :=
  match findCall? state.calls streamId with
  | none => state
  | some call =>
      if call.failure.isSome || call.trailers.isSome || informationalResponse headers then
        state
      else
        let call :=
          if !call.seenHeaders && !(match headers.getAll "content-type" with
              | #[value] => Headers.isGrpcContentType value
              | _ => false) then
            failCallRecord (Status.internal "missing or invalid gRPC response content-type") call
          else if trailers || endStream then
            if call.decode.buffered.isEmpty then
              { call with trailers := some headers }
            else
              failCallRecord (Status.internal
                "server ended the response with an incomplete gRPC message") call
          else
            {
              call with
              seenHeaders := true
              headers
              responseGzip := responseGzipOf headers
            }
        { state with calls := replaceCall state.calls call }

private def handleProtocolEvent (maxReceiveMessageSize : Nat) (state : ConnState)
    (outbound : Array _root_.Http2.Frame) (event : _root_.Http2.Connection.Event) :
    Except Status (ConnState × Array _root_.Http2.Frame) := do
  match event with
  | .headers streamId headers endStream trailers =>
      pure (handleHeadersEvent state streamId headers endStream trailers, outbound)
  | .data streamId payload endStream =>
      match findCall? state.calls streamId with
      | none => pure (state, outbound)
      | some call =>
          if call.failure.isSome || call.trailers.isSome then
            pure (state, outbound)
          else if endStream then
            let status := Status.internal "server ended stream without gRPC trailers"
            let state := { state with
              calls := replaceCall state.calls (failCallRecord status call) }
            let (state, reset) ← resetProtocolStream state streamId .protocolError
            pure (state, outbound ++ reset)
          else
            match processCallData maxReceiveMessageSize call payload with
            | .ok call =>
                pure ({ state with calls := replaceCall state.calls call }, outbound)
            | .error status =>
                let state := { state with
                  calls := replaceCall state.calls (failCallRecord status call) }
                let (state, reset) ← resetProtocolStream state streamId
                  (responseDataFailureResetCode status)
                pure (state, outbound ++ reset)
  | .reset streamId code =>
      let calls := match findCall? state.calls streamId with
        | none => state.calls
        | some call => replaceCall state.calls (failCallRecord (rstStatus code) call)
      pure ({ state with calls }, outbound)
  | .streamError streamId code message =>
      let status := match code with
        | .cancel => Status.cancelled message
        | .refusedStream => Status.error .unavailable message
        | .enhanceYourCalm => Status.resourceExhausted message
        | _ => Status.internal message
      let calls := match findCall? state.calls streamId with
        | none => state.calls
        | some call => replaceCall state.calls (failCallRecord status call)
      pure ({ state with calls }, outbound)
  | .goAway lastStreamId _ _ =>
      pure ({ state with
        calls := state.calls.map fun call =>
          if call.streamId > lastStreamId then
            failCallRecord
              (Status.error .unavailable "connection is shutting down (GOAWAY)") call
          else
            call
      }, outbound)
  | .settingsChanged _ | .settingsAcknowledged | .pingAcknowledged _ | .priority _ =>
      pure (state, outbound)

private def closeFlushTimeoutMs : Nat := 200

private def shutdownSocket (socket : TCP.Socket.Client) : Async Unit := do
  try
    Grpc.Internal.retireTaskWithin (← Async.toIO socket.shutdown) closeFlushTimeoutMs
  catch _ =>
    pure ()

namespace TestSupport

/-- Fault-injection seam over the real bounded queue and socket writer. -/
def enqueueAcknowledged (connection : Connection) (bytes : ByteArray) :
    IO (Except Status (IO.Promise (Except IO.Error Unit))) := do
  return (← enqueueBytesAcknowledged connection bytes).map (·.completion)

def pendingAcknowledgements (connection : Connection) : BaseIO Nat :=
  connection.completions.pendingCount

structure ResponseDataObservation where
  messageCount : Nat
  retainedDecodedBytes : Nat
  retainedAfterOneReceive : Nat
  deriving Inhabited, Repr

/-- Exercise the production response decoder and production queue-pop
accounting without a socket. -/
def processResponseDataForTest (maxReceiveMessageSize : Nat) (responseGzip : Bool)
    (payload : ByteArray) : Except Status ResponseDataObservation := do
  let call ← processCallData maxReceiveMessageSize {
    streamId := 1
    responseGzip := responseGzip
  } payload
  let retainedAfterOneReceive :=
    (popInboundMessage? call).map (·.call.retainedDecodedBytes)
      |>.getD call.retainedDecodedBytes
  pure {
    messageCount := call.inbound.size
    retainedDecodedBytes := call.retainedDecodedBytes
    retainedAfterOneReceive := retainedAfterOneReceive
  }

def retainedDecodedResponseLimitForTest (maxReceiveMessageSize : Nat) : Nat :=
  retainedDecodedResponseLimit maxReceiveMessageSize

def responseDataFailureResetCodeForTest (status : Status) : _root_.Http2.ErrorCode :=
  responseDataFailureResetCode status

/-- Test-only fault injection: retire the socket write side, then verify that
an exact writer ticket reports failure instead of an earlier queue-admission
success. The connection is unusable afterwards. -/
def acknowledgedWriteAfterSocketShutdown (connection : Connection) :
    Async (Except Status Unit) := do
  shutdownSocket connection.socket
  match ← enqueueBytesAcknowledged connection (ByteArray.mk #[0]) with
  | .error status => pure (.error status)
  | .ok ticket => awaitOutboundTicket ticket

end TestSupport

private inductive ReaderEvent where
  | received (chunk? : Option ByteArray)
  | stop
  | failed (status : Status)

private def nextReaderEvent (connection : Connection) : Async ReaderEvent := do
  let transportCases := #[
      Selectable.case (connection.socket.recvSelector connection.config.readSize) fun chunk? =>
        pure (ReaderEvent.received chunk?),
      Selectable.case (Grpc.Internal.safeTokenSelector connection.stopToken) fun _ =>
        pure ReaderEvent.stop,
      Selectable.case (Grpc.Internal.safeTokenSelector connection.writerFailureToken) fun _ => do
        let error? ← connection.writerFailure.get
        let error := error?.getD (IO.userError "connection writer failed")
        pure (ReaderEvent.failed (Status.ofIOError error))
    ]
  match connection.tls with
  | none => Selectable.one transportCases
  | some session =>
      if ← connection.stopToken.isCancelled then return .stop
      -- The last plaintext and close_notify can arrive in the same read.
      -- Deliver those bytes first, then finish without waiting for a TCP FIN.
      if ← session.peerClosed then return .received none
      let event ← Selectable.one <| transportCases.push <|
          Selectable.case session.writerFailureSelector fun _ => do
            let error? ← writerFailure? connection
            let error := error?.getD (IO.userError "TLS record writer failed")
            pure (ReaderEvent.failed (Status.ofIOError error))
      match event with
      | .received (some raw) => pure (.received (← session.feedInbound raw))
      | .received none =>
          -- A bare TCP EOF truncates TLS and stops its record writer.
          if let some error ← writerFailure? connection then
            return .failed (Status.ofIOError error)
          try
            session.receiveEOF
            pure event
          catch err =>
            pure (.failed (Status.error .unavailable (toString err)))
      | _ => pure event

/-- Feed one decrypted chunk through the shared HTTP/2 state machine, then
translate its semantic events into gRPC call state. `true` means the reader
should continue. Shared by the socket path and TLS handshake leftovers. -/
private def processInboundChunk (connection : Connection) (chunk : ByteArray) :
    Async Bool := do
  let (keepGoing, calls) ← connection.state.atomically do
    let state ← get
    if state.dead.isSome then
      pure (false, state.calls)
    else
      match _root_.Http2.Connection.processBytes state.protocol chunk with
      | .error error =>
          let failed := failStateLocked state (Status.ofHttp2Error error)
          set failed
          pure (false, failed.calls)
      | .ok processed =>
          let mut state := { state with protocol := processed.state }
          let mut outbound := processed.outbound
          let mut applicationError? : Option Status := none
          for event in processed.events do
            if applicationError?.isNone then
              match handleProtocolEvent connection.config.maxReceiveMessageSize
                  state outbound event with
              | .ok (next, frames) =>
                  state := next
                  outbound := frames
              | .error status => applicationError? := some status
          let protocolError? := processed.error?
          if let some error := protocolError? then
            match _root_.Http2.Connection.beginGoAway state.protocol error.code
                error.message.toUTF8 with
            | .ok (protocol, goAway) =>
                state := { state with protocol }
                outbound := outbound.push goAway
            | .error _ => pure ()
          let terminal? := applicationError?.orElse fun _ =>
            protocolError?.map Status.ofHttp2Error
          if let some status := terminal? then
            state := failStateLocked state status
          set state
          enqueueFrames connection outbound
          pure (terminal?.isNone, state.calls)
  wake connection
  wakeResponses calls
  notifyTerminals calls
  pure keepGoing

/-- Resolve every completion-aware item left behind after the sole writer
fails. Closing the channel preserves queued items for this drain. -/
private partial def failQueuedOutboundWrites (connection : Connection)
    (error : IO.Error) : Async Unit := do
  match ← await (← connection.outbound.recv) with
  | none => pure ()
  | some request =>
      connection.writerBudget.release request.bytes.size
      if let some completion := request.completion then
        connection.completions.settle completion (.error error)
      failQueuedOutboundWrites connection error

/-- Drain the outbound channel from one cooperative writer.  In particular the
plaintext path awaits `socket.send` in `Async`; it never parks a worker with
`.block`, and FIFO ownership preserves frame order. -/
private partial def writerLoop (connection : Connection) : Async Unit := do
  match ← await (← connection.outbound.recv) with
  | none => pure ()
  | some request =>
      let outcome ← try
        match connection.tls with
        | some session => session.sendAcknowledged request.bytes
        | none => connection.socket.send request.bytes
        pure (Except.ok ())
      catch error => pure (Except.error error)
      connection.writerBudget.release request.bytes.size
      match outcome with
      | .ok () =>
        if let some completion := request.completion then
          connection.completions.settle completion (.ok ())
        writerLoop connection
      | .error err =>
        -- A TLS read error stops pending ACKs without publishing a writer
        -- failure. Leave that teardown to the reader so the stopped ACK
        -- cannot replace the original truncation or alert.
        if connection.tls.isSome && (← writerFailure? connection).isNone then return
        -- Do not mutate connection state here.  Publishing through a sticky
        -- selector wakes the exact reader even while the peer keeps its write
        -- side open; that reader remains the sole failure/retirement owner.
        let first ← poisonWriter connection err
        failQueuedOutboundWrites connection first

private def awaitBackgroundTask (task : AsyncTask Unit) : Async Unit := do
  Grpc.Internal.retireTaskWithin task closeFlushTimeoutMs

private def joinBackgroundTasks (connection : Connection) : Async Unit := do
  let background ← connection.background.get
  match background.writer with
  | some writer => awaitBackgroundTask writer
  | none => pure ()
  match background.reader with
  | some reader =>
      -- The reader converts transport errors into connection state before it
      -- terminates. A task-level error must not skip the other join.
      awaitBackgroundTask reader
  | none => pure ()

private def shutdownConnection (connection : Connection) : Async Unit := do
  -- The reader can own shutdown before the writer resumes from a failed
  -- TLS acknowledgement. Settle its tickets with the same first cause.
  let failure? ← writerFailure? connection
  connection.writerBudget.close
  connection.completions.fail (failure?.getD (IO.userError "gRPC connection closed"))
  failConnection connection ((failure?.map Status.ofIOError).getD
    (Status.cancelled "connection closed locally"))
  discard <| _root_.Http2.CancellationToken.cancel connection.stopToken
    (reason := Std.CancellationReason.shutdown)
  discard <| connection.outbound.close.toBaseIO
  match connection.tls with
  | some session =>
      -- Give the outer writer a bounded flush opportunity before closing the
      -- TLS queue. Session close likewise attempts bounded record retirement;
      -- a blocked native send can outlive cooperative cancellation.
      joinBackgroundTasks connection
      session.close
  | none =>
      -- Attempt write-side shutdown and bounded retirement of both retained
      -- handles; native send interruption is not guaranteed by this runtime.
      shutdownSocket connection.socket
      joinBackgroundTasks connection
  for _ in [:connection.config.writerLimits.maxItems] do
    let some request ← connection.outbound.tryRecv | break
    connection.writerBudget.release request.bytes.size

private def closeConnection (connection : Connection) : Async Unit := do
  let owner ← connection.closeClaimed.atomically do
    if ← get then
      pure false
    else
      set true
      pure true
  if owner then
    try
      shutdownConnection connection
    finally
      connection.closed.resolve ()
  else
    match ← Async.ofTask connection.closed.result? with
    | some () => pure ()
    | none => pure ()

/-- Start the elected close owner without making the reader join itself. The
spawned owner closes the outbound queue and transport, attempts bounded task
retirement, and resolves the shared completion promise for every close caller. -/
private def requestTransportRetirement (connection : Connection) : IO Unit := do
  discard <| Async.toIO (closeConnection connection)

/-- A socket read may win selection just as a send fails. Recheck the
first writer failure at the terminal transition, including after
feedInbound consumes close_notify. -/
private def finishReader (connection : Connection) (readError? : Option Status) : IO Unit := do
  let calls ← connection.state.atomically do
    let cause := (← writerFailure? connection).map Status.ofIOError <|> readError?
    let status := cause.getD (Status.error .unavailable "connection closed by peer")
    modify fun state => failStateLocked state status
    return (← get).calls
  wake connection
  wakeResponses calls
  requestTransportRetirement connection

/-- Connection reader. Runs in `Async`: while idle (no inbound bytes) it suspends
cooperatively instead of parking a worker thread, so open-but-idle connections are
free. Frame handling in the body is ordinary `IO`.  `pending?` carries decrypted
application bytes that arrived before the reader existed (the TLS handshake
leftover); they enter exactly where a decrypted socket chunk would. -/
private partial def readerLoop (connection : Connection)
    (pending? : Option ByteArray := none) : Async Unit := do
  if let some chunk := pending? then
    if ← processInboundChunk connection chunk then
      readerLoop connection none
    else
      requestTransportRetirement connection
    return
  let event ← try nextReaderEvent connection
    catch err => pure (ReaderEvent.failed (Status.ofIOError err))
  match event with
  | .failed status => finishReader connection (some status)
  | .stop =>
      -- The local close owner already owns transport retirement.
      failConnection connection (Status.error .unavailable "connection shut down locally")
  | .received none => finishReader connection none
  | .received (some chunk) =>
      if ← processInboundChunk connection chunk then
        readerLoop connection none
      else
        requestTransportRetirement connection

/-- Publish both exact handles before a reader can see EOF, process TLS
leftovers, or request retirement. The opening preface is already queued. -/
private def startBackgroundTasks (connection : Connection)
    (initialInbound : ByteArray := ByteArray.empty) : BaseIO Unit := do
  let pending? := if initialInbound.isEmpty then none else some initialInbound
  let (readGate, reader) ← Grpc.Internal.gatedTask (α := Unit) fun _ =>
    readerLoop connection pending?
  let (writeGate, writer) ← Grpc.Internal.gatedTask (α := Unit) fun _ =>
    writerLoop connection
  connection.background.set { writer := some writer, reader := some reader }
  writeGate.resolve ()
  readGate.resolve ()

private def clientOpening (config : Config) : IO
    (_root_.Http2.Connection.State × ByteArray) := do
  unless config.writerLimits.maxBytes > 0 && config.writerLimits.maxItems > 0 do
    throw (IO.userError "HTTP/2 writer bounds must be positive")
  if config.readSize == 0 then
    throw (IO.userError "HTTP/2 client readSize must be positive")
  let initialWindowSize := clientInitialStreamWindow config
  if initialWindowSize > _root_.Http2.Connection.maximumWindowSize then
    throw (IO.userError
      "maxReceiveMessageSize exceeds the largest safe HTTP/2 stream receive window")
  let protocol := _root_.Http2.Connection.initial .client (clientSettings config)
  let wire ← ofStatus <| ofHttp2 <| _root_.Http2.Connection.initialWireBytes protocol
  pure (protocol, wire)

private def initializeConnection
    (socket : TCP.Socket.Client) (config : Config)
    (protocol : _root_.Http2.Connection.State) (prefaceWire : ByteArray)
    (tls : Option _root_.Http2.Tls.ClientSession := none)
    (initialInbound : ByteArray := ByteArray.empty) :
    Async Connection := do
  let connection : Connection := {
    socket := socket,
    config := config,
    state := ← Std.Mutex.new {
      protocol := protocol
    },
    outbound := ← Std.CloseableChannel.new,
    writerBudget := ← _root_.Http2.WriterBudget.create config.writerLimits,
    completions := ← _root_.Http2.WriterCompletions.create,
    wakeup := ← Std.Notify.new,
    stopToken := ← Std.CancellationToken.new,
    writerFailure := ← IO.mkRef (none : Option IO.Error),
    writerAdmission := ← Std.Mutex.new (),
    writerFailureToken := ← Std.CancellationToken.new,
    background := ← IO.mkRef {},
    closeClaimed := ← Std.Mutex.new false,
    closed := ← IO.Promise.new,
    tls := tls
  }
  try
    -- The connection preface must be the first bytes this endpoint puts on the
    -- wire (RFC 9113 §3.4), and the outbound channel is the only thing that
    -- orders them.  So the preface is enqueued *before* the reader exists: the
    -- server sends its own SETTINGS without waiting for ours, and a reader
    -- started first can decode that SETTINGS and enqueue its ACK before this
    -- line runs.  The peer then reads a SETTINGS ACK where the preface must be
    -- and kills the connection — a race whose window is exactly the scheduling
    -- delay between spawning the reader and enqueuing here, so it appears only
    -- under load and only on some connections.
    enqueueBytes connection prefaceWire
    if let some error ← connection.writerFailure.get then throw error
    -- TLS-handshake-leftover bytes (the server's 0.5-RTT SETTINGS riding behind
    -- its Finished flight) are handed to the reader, which processes them before
    -- its first socket read; enqueueing our preface first preserves §3.4 order.
    startBackgroundTasks connection initialInbound
    pure connection
  catch error =>
    closeConnection connection
    throw error

private def openingCancelled (cancellation? : Option Std.CancellationToken) : BaseIO Bool :=
  match cancellation? with
  | none => pure false
  | some cancellation => cancellation.isCancelled

private def openingCancelledError (phase : String) : IO.Error :=
  IO.userError s!"{phase} cancelled"

/-- Asynchronously connect, perform the HTTP/2 client preface exchange, and
start the writer and reader tasks. Socket waits suspend cooperatively. The
optional token is the cleanup boundary for opening timeouts: after it is
cancelled, this operation retains its exact native operation until libuv
settles, retires the socket, and then returns an error. Forced task cancellation
is not a cleanup boundary in `Std.Async`. -/
def connectAsync (config : Config := {})
    (cancellation? : Option Std.CancellationToken := none) : Async Connection := do
  -- Finish all pure framing work before acquiring a socket.
  let (protocol, prefaceWire) ← clientOpening config
  if ← openingCancelled cancellation? then
    throw (openingCancelledError "HTTP/2 connection opening")
  let socket ← TCP.Socket.Client.mk
  try
    socket.connect config.address
    if ← openingCancelled cancellation? then
      throw (openingCancelledError "HTTP/2 connection opening")
    socket.noDelay
  catch error =>
    shutdownSocket socket
    throw error
  -- After adoption, rollback belongs to the same close owner as reader
  -- failure. Never issue a second native shutdown from the opening path.
  let connection ← initializeConnection socket config protocol prefaceWire
  if ← openingCancelled cancellation? then
    closeConnection connection
    throw (openingCancelledError "HTTP/2 connection opening")
  pure connection

/-- Synchronous compatibility wrapper for `connectAsync`. -/
def connect (config : Config := {}) : IO Connection :=
  Async.block (connectAsync config)

private def transportConfig (config : Config) : _root_.Http2.Client.Config := {
  address := config.address
  authority := config.authority
  scheme := config.scheme.getD "https"
  readSize := config.readSize
  writerLimits := config.writerLimits
  initialWindowSize := clientInitialStreamWindow config
}

/-- Connect over TLS 1.3 with mandatory h2 ALPN. An empty ALPN list defaults to
h2 and an explicit list must include h2. Only h2 is offered so the handshake
can reject a mismatch before sending a client certificate. -/
def connectTlsAsync (config : Config := {})
    (tlsConfig : _root_.Http2.Client.TlsConfig := {})
    (cancellation? : Option Std.CancellationToken := none) : Async Connection := do
  -- Finish gRPC-specific settings validation before the shared transport owns a
  -- socket. The transport bootstrap performs the generic HTTP/2 and TLS policy
  -- validation, handshake, chain validation, and hostname verification.
  let (protocol, prefaceWire) ← clientOpening config
  unless tlsConfig.alpnProtocols.isEmpty || tlsConfig.alpnProtocols.contains "h2" do
    throw (IO.userError "gRPC TLS requires offering the h2 ALPN protocol")
  let bootstrap ← _root_.Http2.Client.bootstrapTlsAsync (transportConfig config)
    { tlsConfig with alpnProtocols := #["h2"], requireAlpn := true } cancellation?
  try
    if ← bootstrap.session.peerClosed then
      throw (IO.userError "TLS peer closed session during handshake")
    unless (← bootstrap.session.alpnSelected) == some "h2" do
      throw (IO.userError "TLS peer did not negotiate the h2 ALPN protocol")
    if ← openingCancelled cancellation? then
      throw (openingCancelledError "HTTP/2 TLS adoption")
  catch error =>
    bootstrap.close
    throw error
  -- From here on, cancellation and reader failure share one close owner.
  let connection ← initializeConnection bootstrap.session.socket config protocol prefaceWire
    (some bootstrap.session) bootstrap.initialInbound
  if ← openingCancelled cancellation? then
    closeConnection connection
    throw (openingCancelledError "HTTP/2 TLS adoption")
  pure connection

/-- Synchronous compatibility wrapper for `connectTlsAsync`. -/
def connectTls (config : Config := {})
    (tlsConfig : _root_.Http2.Client.TlsConfig := {}) : IO Connection :=
  Async.block (connectTlsAsync config tlsConfig)

/-- Cooperatively close the connection and retire its exact reader and writer tasks.

The socket API exposes a write-side shutdown rather than an explicit handle
close. The FIN lets a peer observe EOF; each drain and shutdown wait is bounded,
so a non-reading peer cannot make `close` hang or park a worker. Each bounded
operation retains its exact task, cancels it when the bound expires, and consumes
it if it has settled. A hard `uv_close` is not exposed; finalization releases the
native handle after remaining `Connection`/promise references are gone.
-/
def close (connection : Connection) : Async Unit :=
  closeConnection connection

namespace Call

/-- The scope monitor and explicit cancellation both use the certified
transition. Only the successful monitor commit installs a raw reason. -/
private def cancelActive (call : Call) (includePendingOk : Bool)
    (reason : Option Grpc.CancellationReason := none) : Async Bool := do
  let cancelled ← call.connection.state.atomically do
    let state ← get
    match findCall? state.calls call.streamId with
    | none => pure none
    | some record =>
        let writePending := (← pendingWrite? record).isSome
        match cancelActiveRecord? record includePendingOk writePending with
        | none => pure none
        | some record => do
          let record := { record with localCancellationReason := reason }
          let state := { state with calls := replaceCall state.calls record }
          set (← closeRequestLocked call.connection state call.streamId)
          pure (some record)
  -- Resolving the ACK can resume finish, which takes the same mutex.
  let some record := cancelled | return false
  retireRequestWrite call.connection record
  record.wakeResponse
  wake call.connection
  -- The monitor is itself the caller when a reason is supplied.
  if reason.isNone then retireMonitor record.monitor
  return true

end Call

/-- Wait for a final terminal event or scope expiry. The first peer OK
can still be superseded while the writer owns an unsettled request. In that
case continue observing the same scope against that exact ticket. -/
private def monitorCall (call : Call) (scope : CallScope)
    (terminal : Grpc.Internal.OneShot (Option OutboundTicket)) : Async Unit := do
  let reason ← try
    match ← scope.awaitSelector terminal.selector with
    | .error reason => pure reason
    | .ok none => return
    | .ok (some ticket) =>
      match ← scope.awaitSelector (← Grpc.Internal.taskSelector ticket.completion.result?) with
      | .ok _ => return
      | .error reason => pure reason
  catch _ =>
    -- A failed timer/selector must never silently drop local enforcement.
    pure Grpc.CancellationReason.cancelled
  discard <| call.cancelActive true (some reason)

/-- A local admission failure has no stream and no peer status. -/
inductive StartError where
  | cancelled
  | deadlineExceeded
  | failed (status : Status)

/-- Admission can include the complete payload of a fixed single-request
exchange. Incremental and certified unary calls always start headers-only. -/
private structure StartedCall where
  call : Call
  sentAtAdmission : Bool

private inductive StartStep where
  | opened (started : StartedCall) (publish : Option (IO.Promise Unit))
  | wait
  | failed (error : StartError)

/-- The state may have changed between finding the peer full and registering
the selector. Check again under the same lock that protects stream creation,
so a notification in that interval cannot be lost. -/
private def capacitySelector (connection : Connection) : Selector Unit := {
  connection.wakeup.selector with
  registerFn := fun waiter => do
    let ready ← connection.state.atomically do
      let state ← get
      if state.dead.isSome || state.protocol.peerGoAwayLastStream?.isSome ||
          peerStreamCapacityAvailable state then
        pure true
      else
        connection.wakeup.state.atomically do
          modify fun st => { st with consumers := st.consumers.enqueue (.select waiter) }
        pure false
    if ready then
      discard <| (Std.Notify.Consumer.select waiter).resolve ()
}

/-- A single-use absolute alarm. Only start the clock observer at selector
registration. Recheck early/finite native timer wakes, and join the observer
when another selector wins. Disarm is idempotent even before registration. -/
def deadlineSelector (deadline : MonoInstantNs) : IO (Selector Unit) := do
  let stop ← Grpc.Internal.OneShot.new (α := Unit)
  let timer ← IO.mkRef (none : Option (AsyncTask (Option Unit)))
  return {
    tryFn := do
      return if deadline.expiredAt (← MonoInstantNs.now) then some () else none
    registerFn := fun waiter => do
      let task ← Async.toIO (Grpc.Internal.selectUntil stop.selector (some deadline))
      timer.set (some task)
      BaseIO.chainTask task fun
        | .ok (some ()) => pure ()
        | .ok none => waiter.race (pure ()) fun promise => promise.resolve (.ok ())
        | .error err => waiter.race (pure ()) fun promise => promise.resolve (.error err)
    unregisterFn := do
      discard <| stop.resolve ()
      if let some task ← timer.swap none then discard <| Async.ofTask task
  }

private structure Admission where
  unaryResponse : Bool
  scope : CallScope
  owner : Option CancellationSignal := none
  monitor : Bool := false
  singleRequest : Option ByteArray := none

private def Admission.failure? (admission : Admission) : BaseIO (Option StartError) := do
  if let some signal := admission.owner then
    if let some reason ← signal.reason? then
      return some (if reason == .deadline then .deadlineExceeded else .cancelled)
  match ← admission.scope.stopped? with
  | none => return none
  | some .deadline => return some .deadlineExceeded
  | some _ => return some .cancelled

/-- Selection unregisters both losing signals even if peer capacity never
changes. Recheck the full admission predicate after every wake. -/
private def waitForCapacity (connection : Connection) (admission : Admission) : Async Unit := do
  let mut choices := #[Selectable.case (capacitySelector connection) fun _ => pure ()]
  if let some signal := admission.scope.cancellation then
    choices := choices.push (Selectable.case signal.selector fun _ => pure ())
  if let some owner := admission.owner then
    choices := choices.push (Selectable.case owner.selector fun _ => pure ())
  discard <| Grpc.Internal.selectUntil (← Selectable.combine choices) admission.scope.deadline

/-- A complete small fixed request can share the HEADERS admission and
its exact FIFO ticket. Stay within one frame of work under the mutex.
Insufficient credit, larger requests and encoding failures all take the
normal incremental path with its existing limits and error handling. -/
private def initialData? (config : Config) (protocol : _root_.Http2.Connection.State)
    (streamId : Nat) (headers : ByteArray) (request : Option ByteArray) :
    Option (_root_.Http2.Connection.State × ByteArray) := do
  let message ← request
  let size := message.size + Message.prefixLength
  let total := headers.size + _root_.Http2.frameHeaderSize + size
  guard (message.size ≤ config.maxSendMessageSize &&
    total ≤ min config.writerLimits.maxBytes _root_.Http2.defaultMaxFramePayloadLength)
  let data ← (Message.encode { data := message }).toOption
  let (protocol, frames) ← (_root_.Http2.Connection.sendData protocol streamId data true).toOption
  let wire ← (_root_.Http2.Frame.encodeBatch frames).toOption
  return (protocol, headers ++ wire)

private def tryStart (connection : Connection) (path : String)
    (options : Option String → CallOptions) (admission : Admission) : IO StartStep :=
  connection.state.atomically fun ref => do
    let state ← ref.get
    if let some failure ← admission.failure? then return .failed failure
    if let some status := state.dead then return .failed (.failed status)
    if state.protocol.peerGoAwayLastStream?.isSome then
      return .failed (.failed
        (Status.error .unavailable "connection is shutting down (GOAWAY)"))
    unless peerStreamCapacityAvailable state do return .wait
    -- Materialize the wire timeout only after capacity is available.
    let .ok timeout ← Deadline.remainingHeaderValue? admission.scope.deadline
      | return .failed .deadlineExceeded
    let metadata := requestMetadata connection path { options timeout with timeout }
    let candidate := ofHttp2 <| _root_.Http2.Connection.openStream state.protocol metadata
    if let some failure ← admission.failure? then return .failed failure
    match candidate with
    | .error status => pure (.failed (.failed status))
    | .ok (protocol, streamId, frames) =>
      let wire ← match ofHttp2 <| _root_.Http2.Frame.encodeBatch frames with
        | .error status => return .failed (.failed status)
        | .ok wire => pure wire
      let (protocol, wire, sentAtAdmission) :=
        match initialData? connection.config protocol streamId wire admission.singleRequest with
        | some (next, batch) => (next, batch, true)
        | none => (protocol, wire, false)
      -- Both signals are sticky. The first successful read of this final
      -- check is the admission point. Never nest the two signal locks.
      if let some failure ← admission.failure? then return .failed failure
      let requestWrite ← enqueueBytesAcknowledged connection wire
      if let .error status := requestWrite then
        ref.set (failStateLocked state status)
        return .failed (.failed status)
      let remainingResponses := if admission.unaryResponse then some 1 else none
      let call : Call := { connection, streamId }
      let (monitor, publish) ← if admission.monitor then do
          let terminal ← Grpc.Internal.OneShot.new
          let (gate, task) ← Grpc.Internal.gatedTask (α := Unit) fun
            | some () => monitorCall call admission.scope terminal
            | none => pure ()
          pure (some ({ terminal, task } : CallMonitor), some gate)
        else pure (none, none)
      let record : CallRecord := { streamId, requestWrite, remainingResponses, monitor }
      ref.set { state with protocol, calls := state.calls.push record }
      pure (.opened { call, sentAtAdmission } publish)

private partial def startLoop (connection : Connection) (path : String)
    (options : Option String → CallOptions) (admission : Admission) : Async (Except StartError StartedCall) := do
  match ← tryStart connection path options admission with
  | .opened started publish =>
      if let some gate := publish then gate.resolve ()
      pure (.ok started)
  | .failed error => pure (.error error)
  | .wait =>
      waitForCapacity connection admission
      startLoop connection path options admission

/-- Admission for the certified unary owner. Its own timer and cancellation
race own the admitted handle, so there is no raw monitor. Build confidential
metadata with the remaining wire timeout only at stream admission. -/
def startBefore (connection : Connection) (path : String) (deadline : MonoInstantNs)
    (cancellation : Option CancellationSignal) (options : Option String → CallOptions)
    (owner : Option CancellationSignal := none) : Async (Except StartError Call) := do
  let owner ← match owner, cancellation with
    | some token, some signal => do
        if ← token.same signal then pure none else pure owner
    | _, _ => pure owner
  let result ← startLoop connection path options {
    unaryResponse := true, scope := { deadline := some deadline, cancellation }, owner }
  return result.map (·.call)

private def startCall (connection : Connection) (path : String) (options : CallOptions)
    (unaryResponse : Bool) (singleRequest : Option ByteArray := none) :
    Async (Except Status StartedCall) := do
  let scope ← match ← options.invocationScope with
    | .ok scope => pure scope
    | .error status => return .error status
  let monitor := scope.deadline.isSome || scope.cancellation.isSome
  let result ← startLoop connection path (fun timeout => { options with timeout })
    { unaryResponse, scope, monitor, singleRequest }
  match result with
  | .ok started => return .ok started
  | .error (.failed status) => return .error status
  | .error .deadlineExceeded => return .error Deadline.exceededStatus
  | .error .cancelled =>
    let reason ← scope.stopped?
    return .error (reason.getD .cancelled).toStatus

/-- Open a stream and enqueue request HEADERS. The scope covers waiting
for peer capacity and the whole admitted call. Use `Call.finish` to consume
the terminal record, or use `withCall` for scoped incremental ownership. -/
def start (connection : Connection) (path : String) (options : CallOptions := {}) :
    Async (Except Status Call) := do
  return (← startCall connection path options false).map (·.call)

namespace Call

private inductive SendStep where
  | wait (waiter : AsyncTask Unit)
  | sent (bytes : Nat)
  | failed (status : Status)

/-- The terminal status of a call whose server already finished: its failure,
or the decoded trailer status when the server completed the RPC early. -/
private def earlyTerminalStatus (record : CallRecord) : Status :=
  match record.effectiveFailure? with
  | some status => status
  | none =>
      match record.trailers with
      | none => Status.internal "gRPC call is not finished"
      | some trailers =>
          match Headers.statusFromTrailers trailers with
          | .error status => status
          | .ok status =>
              if status.isOk then
                Status.internal "server already completed the call"
              else
                status

/-- Commit request DATA and its queue admission under the same connection
lock. A synchronous rejection must fail the call before the reader can
install early OK trailers, including for the empty END_STREAM frame. -/
private def sendDataLocked (call : Call) (state : ConnState) (record : CallRecord) (bytes : ByteArray)
    (endStream : Bool := false) : Std.AtomicT ConnState IO (Except Status Unit) := do
  let (protocol, frames) ← match ofHttp2 <|
      _root_.Http2.Connection.sendData state.protocol call.streamId bytes endStream with
    | .error status => return .error status
    | .ok result => pure result
  let wire ← match ofHttp2 <| _root_.Http2.Frame.encodeBatch frames with
    | .error status => return .error status
    | .ok wire => pure wire
  let requestWrite ← enqueueBytesAcknowledged call.connection wire
  -- No finish can be awaiting the old ticket while the request is open.
  retireRequestWrite call.connection record
  let state := { state with calls := replaceCall state.calls { record with requestWrite } }
  if let .error status := requestWrite then
    set (failStateLocked state status)
    return .error status
  set { state with protocol }
  return .ok ()

private def observeTerminal (call : Call) : Async Unit := do
  let record ← call.connection.state.atomically do
    return findCall? (← get).calls call.streamId
  if let some record := record then
    record.wakeResponse
    notifyTerminal record

private partial def sendChunks (call : Call) (payload : ByteArray) (offset : Nat) :
    Async (Except Status Unit) := do
  if offset >= payload.size then
    pure (.ok ())
  else
    let step ← call.connection.state.atomically (m := IO) do
      let state ← get
      match findCall? state.calls call.streamId with
      | none => pure (SendStep.failed (state.dead.getD (Status.internal "gRPC call is no longer active")))
      | some record =>
          if record.effectiveFailure?.isSome || record.trailers.isSome then
            pure (SendStep.failed (earlyTerminalStatus record))
          else
            match _root_.Http2.Connection.stream? state.protocol call.streamId with
            | none => pure (SendStep.failed
                (Status.internal "gRPC HTTP/2 stream is no longer active"))
            | some stream =>
                if !stream.phase.localOpen then
                  pure (SendStep.failed (Status.internal "send after closeSend"))
                else
                  let available := _root_.Http2.Connection.outboundCredit?
                    state.protocol call.streamId |>.getD 0
                  if available == 0 then
                    let waiter ← call.connection.wakeup.wait
                    pure (SendStep.wait waiter)
                  else
                    let sendSize := Nat.min available (payload.size - offset)
                    let chunk := payload.extract offset (offset + sendSize)
                    match ← sendDataLocked call state record chunk with
                    | .error status => pure (SendStep.failed status)
                    | .ok () => pure (SendStep.sent sendSize)
    match step with
    | .wait waiter => do
        awaitWaiter waiter
        sendChunks call payload offset
    | .sent bytes => sendChunks call payload (offset + bytes)
    | .failed status =>
        call.observeTerminal
        pure (.error status)

/-- Send one request message, waiting for flow-control window as needed. -/
def send (call : Call) (message : ByteArray) : Async (Except Status Unit) := do
  if message.size > call.connection.config.maxSendMessageSize then
    pure (.error (Status.resourceExhausted
      s!"gRPC request message exceeds configured size limit \
        {call.connection.config.maxSendMessageSize}"))
  else
    match Message.encode { data := message } with
    | .error status => pure (.error status)
    | .ok encoded => sendChunks call encoded 0

/-- Early trailers can leave a stream open locally. In that case the final
DATA or a reset during finish frees the peer's slot without another read. -/
private def withStreamRelease (call : Call) (action : Std.AtomicT ConnState IO α) : IO α := do
  let active := fun (state : ConnState) =>
    state.protocol.peerSettings.maxConcurrentStreams.isSome &&
      (_root_.Http2.Connection.stream? state.protocol call.streamId).any (·.phase != .closed)
  let (result, released) ← call.connection.state.atomically do
    let wasActive := active (← get)
    let result ← action
    pure (result, wasActive && !active (← get))
  if released then wake call.connection
  pure result

/-- Half-close with an empty END_STREAM. If peer trailers arrived first,
release the remaining request side without replacing its last write ticket. -/
def closeSend (call : Call) : Async (Except Status Unit) := do
  let result ← withStreamRelease call do
    let state ← get
    let some record := findCall? state.calls call.streamId
      | return .error (state.dead.getD (Status.internal "gRPC call is no longer active"))
    if let some status := record.effectiveFailure? then return .error status
    if record.trailers.isSome then
      -- Once a peer terminal has been published, never replace the exact
      -- request ticket that determines whether its OK is provisional.
      set (← closeRequestLocked call.connection state call.streamId)
      return .ok ()
    let some stream := _root_.Http2.Connection.stream? state.protocol call.streamId
      | return .error (Status.internal "gRPC HTTP/2 stream is no longer active")
    if !stream.phase.localOpen then return .ok ()
    sendDataLocked call state record ByteArray.empty true
  if let .error _ := result then call.observeTerminal
  return result

private inductive RecvStep where
  | message (data : ByteArray)
  | failedAfterMessage (data : ByteArray) (record : CallRecord)
  | done (record : CallRecord)
  | wait (waiter : AsyncTask Unit)
  | failed (status : Status) (monitor : Option CallMonitor)

private partial def recvLoop (call : Call) : Async (Except Status (Option ByteArray)) := do
  let step ← call.connection.state.atomically (m := IO) do
    let state ← get
    match findCall? state.calls call.streamId with
    | none =>
        pure (RecvStep.failed (state.dead.getD (Status.internal "gRPC call is no longer active")) none)
    | some record =>
      match popInboundMessage? record with
      | some popped =>
          let data := popped.data
          let credit := popped.wireCredit
          let terminal := record.effectiveFailure?.isSome || record.trailers.isSome
          let record := popped.call
          if credit > 0 && !terminal then
            match ofHttp2 <| _root_.Http2.Connection.acknowledgeData
                state.protocol call.streamId credit with
            | .error status =>
                let record := failCallRecord status record
                set { state with calls := replaceCall state.calls record }
                pure (RecvStep.failedAfterMessage data record)
            | .ok (protocol, frames) =>
                set {
                  state with
                  protocol
                  calls := replaceCall state.calls record
                }
                enqueueFrames call.connection frames
                pure (RecvStep.message data)
          else
            set { state with calls := replaceCall state.calls record }
            pure (RecvStep.message data)
      | none =>
          match record.effectiveFailure? with
          | some status => pure (RecvStep.failed status record.monitor)
          | none =>
              if record.trailers.isSome then
                pure (RecvStep.done record)
              else
                match state.dead with
                  | some status => pure (RecvStep.failed status record.monitor)
                  | none =>
                      pure (RecvStep.wait (← responseWaiter state record))
  match step with
  | .message data => pure (.ok (some data))
  | .failedAfterMessage data record =>
      record.wakeResponse
      wake call.connection
      retireMonitor record.monitor
      pure (.ok (some data))
  | .done record =>
      notifyTerminal record
      pure (.ok none)
  | .wait waiter => do
      awaitWaiter waiter
      recvLoop call
  | .failed status monitor =>
      retireMonitor monitor
      pure (.error status)

/-- Receive the next response message; `none` after the server's trailers.
Buffered messages are delivered before any failure is reported. -/
def recv? (call : Call) : Async (Except Status (Option ByteArray)) :=
  recvLoop call

private inductive FinishStep where
  | finished (record : CallRecord) (trailers : _root_.Http2.Headers)
  | failed (status : Status) (monitor : Option CallMonitor)
  | wait (waiter : AsyncTask Unit)
  | waitWrite (ticket : OutboundTicket)

/-- Wait for the call's terminal state and remove it from the connection.
Returns the server's gRPC status plus initial headers and trailers; transport
failures (RST_STREAM, GOAWAY, connection loss) surface as the error case. -/
partial def finish (call : Call) : Async (Except Status (Status × _root_.Http2.Headers × _root_.Http2.Headers)) := do
  let step ← withStreamRelease call do
    let state ← get
    match findCall? state.calls call.streamId with
    | none =>
        pure (FinishStep.failed (state.dead.getD (Status.internal "gRPC call is no longer active")) none)
    | some record =>
        match record.effectiveFailure? with
        | some status =>
            set (← retireCallLocked call.connection state record)
            pure (FinishStep.failed status record.monitor)
        | none =>
            match record.trailers with
            | some trailers =>
                if let some ticket ← pendingOkWrite? record then
                  set (← closeRequestLocked call.connection state call.streamId)
                  return FinishStep.waitWrite ticket
                set (← retireCallLocked call.connection state record)
                pure (FinishStep.finished record trailers)
            | none =>
                match state.dead with
                | some status =>
                    set (← retireCallLocked call.connection state record)
                    pure (FinishStep.failed status record.monitor)
                | none =>
                    pure (FinishStep.wait (← responseWaiter state record (terminalOnly := true)))
  match step with
  | .finished record trailers =>
      retireMonitor record.monitor
      let status ← match Headers.statusFromTrailers trailers with
        | .error failure => return .error failure
        | .ok status => pure status
      -- Peer rejection is authoritative. Only success depends on the writer,
      -- and waiting must never hold the connection lock.
      if status.isOk then
        let ticket ← match record.requestWrite with
          | .error failure => return .error failure
          | .ok ticket => pure ticket
        if let .error failure ← awaitOutboundTicket ticket then
          -- Reader teardown can settle pending tickets with a generic close.
          let dead ← call.connection.state.atomically do pure (← get).dead
          return .error (dead.getD failure)
      return .ok (status, record.headers, trailers)
  | .failed status monitor =>
      retireMonitor monitor
      pure (.error status)
  | .wait waiter => do
      awaitWaiter waiter
      finish call
  | .waitWrite ticket => do
      -- Either the writer or cancellation settles this exact ticket. Recheck
      -- the call under the lock so a committed cancellation wins an ACK race.
      discard <| Async.ofTask ticket.completion.result?
      finish call

/-- Cancel an active call, including a provisional OK awaiting its writer.
Completed calls and authoritative peer errors return `false`. -/
def cancelIfActive (call : Call) : Async Bool := do
  let committed ← cancelActive call true
  unless committed do call.observeTerminal
  return committed

/-- Cancel the call locally and reset the stream on the server. -/
def cancel (call : Call) : Async Unit := do
  discard <| cancelIfActive call

/-- Abandon an unconsumed handle on scope exit, including exceptional exit.
A previous finish already removed it and joined its monitor. -/
private def release (call : Call) : Async Unit := do
  let active ← call.connection.state.atomically do
    return (findCall? (← get).calls call.streamId).isSome
  if active then
    call.cancel
    discard <| call.finish

end Call

/-- Scope an incremental call. The body may finish the call explicitly.
Early return and exceptions cancel and retire any still-open stream. -/
def withCall (connection : Connection) (path : String)
    (body : Call → Async (Except Status α)) (options : CallOptions := {}) :
    Async (Except Status α) := do
  let call ← match ← start connection path options with
    | .error status => return .error status
    | .ok call => pure call
  try body call finally call.release

private partial def collectResponses (call : Call) (out : Array ByteArray) :
    Async (Array ByteArray) := do
  match ← call.recv? with
  | .ok (some message) => collectResponses call (out.push message)
  | .ok none => pure out
  | .error _ => pure out

private def exchange (started : StartedCall) (requests : Array ByteArray) :
    Async (Except Status CallResult) := do
  let call := started.call
  let mut sendFailure : Option Status := none
  unless started.sentAtAdmission do
    for request in requests do
      if let .error status ← call.send request then
        sendFailure := some status
        break
    if sendFailure.isNone then
      if let .error status ← call.closeSend then sendFailure := some status
  if let some status := sendFailure then
    -- Only a local rejection (e.g. the send limit) leaves the call active
    -- without END_STREAM. If a failure or peer trailers already won, use
    -- finish just as we would if they arrived after the half-close.
    if ← call.cancelActive false then
      discard <| call.finish
      return .error status
  let messages ← collectResponses call #[]
  match ← call.finish with
  | .ok (status, headers, trailers) =>
      -- Peer rejection is authoritative, but early OK cannot turn a failed
      -- request transmission into a successful RPC.
      let status := if status.isOk then sendFailure.getD status else status
      pure (.ok { headers, trailers, messages, status })
  | .error status => pure (.error status)

private def callRawResult (connection : Connection) (path : String) (requests : Array ByteArray)
    (options : CallOptions) (unaryResponse : Bool := false) : Async (Except Status CallResult) := do
  let singleRequest := if requests.size == 1 then requests[0]? else none
  let result ← try startCall connection path options unaryResponse singleRequest
    catch error => return .error (Status.ofIOError error)
  let started ← match result with
    | .ok started => pure started
    | .error status => return .error status
  try exchange started requests
  catch error =>
    started.call.release
    return .error (Status.ofIOError error)

/-- Issue a fixed list of requests. Peer trailers are part of the result.
Local scope failures and transport failures preserve their typed status. -/
def callRaw (connection : Connection) (path : String) (requests : Array ByteArray)
    (options : CallOptions := {}) : Async (Except Status CallResult) :=
  callRawResult connection path requests options

/-- Unary call: exactly one request and one response message. -/
def call (connection : Connection) (path : String) (request : ByteArray)
    (options : CallOptions := {}) : Async (Except Status (_root_.Http2.Headers × ByteArray)) := do
  try
    let result ← match ← callRawResult connection path #[request] options (unaryResponse := true) with
      | .ok result => pure result
      | .error status => return .error status
    if result.status.code != Code.ok then
      pure (.error result.status)
    else if h : result.messages.size = 1 then
      pure (.ok (result.trailers, result.messages[0]))
    else
      pure (.error (Status.internal
        s!"expected exactly one response message, got {result.messages.size}"))
  catch err =>
    pure (.error (Status.ofIOError err))

/-- Server-streaming call: one request message, any number of responses. -/
def serverStreaming (connection : Connection) (path : String) (request : ByteArray)
    (options : CallOptions := {}) : Async (Except Status CallResult) :=
  callRaw connection path #[request] options

end Client
end Grpc
