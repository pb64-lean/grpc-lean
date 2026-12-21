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
wrappers) is in the `Async` monad: when a call must wait (for send-window credit,
an inbound message, or terminal state) it awaits a `Std.Notify` signal that the
reader fires on every state change, suspending cooperatively and returning its
worker to the pool rather than parking a thread. This lets thousands of calls be
in flight concurrently (e.g. via `Async.concurrentlyAll`) on a small pool; drive
one to completion synchronously with `Async.block`. Connection setup (`connect` /
`connectTls`) stays in `IO`; `close` is cooperative `Async` like the call API.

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
  /-- Raw grpc-timeout header value, e.g. "5S" or "250m". -/
  timeout : Option String := none

namespace CallOptions

/-- Set the call's deadline from a `Timeout`, rather than a raw header value. -/
def withTimeout (options : CallOptions) (timeout : Timeout) : CallOptions :=
  { options with timeout := some timeout.render }

/-- Give this call the time still left on an inbound request's deadline.

A handler serving a request with a `grpc-timeout` receives the request's
absolute deadline as `request.deadline` (or `context.deadline` for a typed
handler registered with `register*CodecWithContext`); passing it here sends the
*remaining* time as the downstream `grpc-timeout`, so the downstream server
cannot outlive the caller's own deadline.

`.error DEADLINE_EXCEEDED` when nothing is left: issuing the call would only
burn a connection on work whose result can no longer be used, and a handler
should return that status instead.  A request with no deadline propagates none,
leaving `options.timeout` untouched. -/
def propagating (options : CallOptions) (deadline? : Option MonoInstantNs) :
    IO (Except Status CallOptions) := do
  match ← Deadline.remaining? deadline? with
  | .unbounded => pure (.ok options)
  | .remaining timeout => pure (.ok (options.withTimeout timeout))
  | .exceeded => pure (.error Deadline.exceededStatus)

end CallOptions

structure CallResult where
  headers : _root_.Http2.Headers := _root_.Http2.Headers.empty
  trailers : _root_.Http2.Headers := _root_.Http2.Headers.empty
  messages : Array ByteArray := #[]
  status : Status := Status.ok

private structure OutboundTicket where
  completion : IO.Promise (Except IO.Error Unit)
  id : Option Nat := none

/-- Per-stream client-side state, mutated by the connection reader task and
polled by call handles under the connection mutex. -/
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
  /-- The single FIFO writer stops at its first error, so the last request
  ticket covers all earlier HEADERS and DATA, including across chunks. -/
  private requestWrite : Except Status OutboundTicket :=
    .error (Status.internal "missing request write acknowledgement")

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
  /-- Signalled by the reader on any state change (window credit, message delivery,
  terminal state, death) to wake waiters in `send`/`recv?`/`finish` without polling. -/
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
      match ← (Std.CloseableChannel.Sync.send connection.outbound { bytes }).toBaseIO with
      | .ok () => pure ()
      | .error _ =>
        connection.writerBudget.release bytes.size
        discard <| poisonWriter connection (IO.userError "gRPC connection writer is closed")

private def enqueueFrames (connection : Connection)
    (frames : Array _root_.Http2.Frame) : IO Unit := do
  unless frames.isEmpty do
    match ofHttp2 <| _root_.Http2.Frame.encodeBatch frames with
    | .ok bytes => enqueueBytes connection bytes
    | .error _ => pure ()

/-- Enqueue bytes in FIFO order and return the exact writer completion ticket.
The synchronous channel operation performs bounded queue admission; the
ticket is resolved after the plaintext socket write or inner TLS record write. -/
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
    let admitted ← (Std.CloseableChannel.Sync.send connection.outbound {
      bytes := bytes,
      completion := some id
    }).toBaseIO
    match admitted with
    | .ok () => pure (.ok { completion, id := some id })
    | .error _ =>
        connection.writerBudget.release bytes.size
        let error ← poisonWriter connection (IO.userError "connection writer is closed")
        pure (.error (Status.ofIOError error))

private def awaitOutboundTicket (ticket : OutboundTicket) : Async (Except Status Unit) := do
  match ← Async.ofTask ticket.completion.result? with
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

private def failConnection (connection : Connection) (status : Status) : IO Unit := do
  connection.state.atomically do
    modify fun state => failStateLocked state status
  wake connection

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

private def waitTaskWithin (task : AsyncTask α) (timeoutMs : Nat) : Async Bool := do
  let mut finished ← IO.hasFinished task
  for _ in [0:timeoutMs] do
    if finished then break
    Std.Async.sleep (Std.Time.Millisecond.Offset.ofNat 1)
    finished ← IO.hasFinished task
  pure finished

private def retireFinishedTask (task : AsyncTask α) : Async Unit := do
  if ← IO.hasFinished task then
    try discard <| Async.ofAsyncTask task catch _ => pure ()

private def retireTaskWithin (task : AsyncTask α) (timeoutMs : Nat) : Async Unit := do
  unless ← waitTaskWithin task timeoutMs do IO.cancel task
  retireFinishedTask task

private def shutdownSocket (socket : TCP.Socket.Client) : Async Unit := do
  try
    retireTaskWithin (← Async.toIO socket.shutdown) closeFlushTimeoutMs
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
  let keepGoing ← connection.state.atomically do
    let state ← get
    if state.dead.isSome then
      pure false
    else
      match _root_.Http2.Connection.processBytes state.protocol chunk with
      | .error error =>
          set (failStateLocked state (Status.ofHttp2Error error))
          pure false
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
          pure terminal?.isNone
  wake connection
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
  retireTaskWithin task closeFlushTimeoutMs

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
  connection.state.atomically do
    let cause := (← writerFailure? connection).map Status.ofIOError <|> readError?
    let status := cause.getD (Status.error .unavailable "connection closed by peer")
    modify fun state => failStateLocked state status
  wake connection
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

private def startBackgroundTasks (connection : Connection)
    (initialInbound : ByteArray := ByteArray.empty) : IO Unit := do
  let pending? := if initialInbound.isEmpty then none else some initialInbound
  let reader ← Async.toIO (readerLoop connection pending?)
  connection.background.set { reader := some reader }
  let writer ← Async.toIO (writerLoop connection)
  connection.background.set { writer := some writer, reader := some reader }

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
    IO Connection := do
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
    Async.block (closeConnection connection)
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
      shutdownSocket socket
      throw (openingCancelledError "HTTP/2 connection opening")
    socket.noDelay
    let connection ← initializeConnection socket config protocol prefaceWire
    if ← openingCancelled cancellation? then
      closeConnection connection
      throw (openingCancelledError "HTTP/2 connection opening")
    pure connection
  catch error =>
    -- Once `connect` has returned or thrown, there is no pending receive owned
    -- by this adapter. Shut down every socket that was not transferred into a
    -- successfully returned `Connection`; finalization then releases its handle.
    shutdownSocket socket
    throw error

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

/-- A local admission failure has no stream and no peer status. -/
inductive StartError where
  | cancelled
  | deadlineExceeded
  | failed (status : Status)

private inductive StartStep where
  | opened (call : Call)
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

/-- Register a timer against an absolute monotonic deadline. Compute the
remaining duration at registration, even if earlier selectors had to wait for
a lock. Unregistering or disarming the timer is idempotent. -/
def deadlineSelector (deadlineMs : Nat) : IO (Selector Unit) := do
  let timer ← IO.mkRef (none : Option Sleep)
  pure {
    tryFn := do
      if deadlineMs ≤ (← IO.monoMsNow) then pure (some ()) else pure none
    registerFn := fun waiter => do
      let remaining := deadlineMs - (← IO.monoMsNow)
      let sleeper ← Sleep.mk (Std.Time.Millisecond.Offset.ofNat remaining)
      timer.set (some sleeper)
      sleeper.selector.registerFn waiter
    unregisterFn := do
      if let some sleeper ← timer.swap none then sleeper.stop
  }

private structure Admission where
  unaryResponse : Bool := false
  deadlineMs : Option Nat := none
  cancellation : Option Grpc.Cancellation := none
  owner : Option Grpc.Cancellation := none

private def Admission.isCancelled (admission : Admission) : IO Bool := do
  for token in [admission.cancellation, admission.owner] do
    if let some token := token then
      if ← token.isCancelled then return true
  return false

/-- Selector cleanup removes the losing waiters even when the peer never
changes its stream limit. The monitor and original owner can wake us
independently. -/
private def waitForCapacity (connection : Connection) (admission : Admission) : Async Unit := do
  let mut choices := #[Selectable.case (capacitySelector connection) fun _ => pure ()]
  if let some token := admission.cancellation then
    choices := choices.push (Selectable.case token.selector fun _ => pure ())
  if let some owner := admission.owner then
    choices := choices.push (Selectable.case owner.selector fun _ => pure ())
  if let some deadline := admission.deadlineMs then
    choices := choices.push (Selectable.case (← deadlineSelector deadline) fun _ => pure ())
  Selectable.one choices

private def tryStart (connection : Connection) (path : String)
    (options : Nat → CallOptions) (admission : Admission) : IO StartStep :=
  connection.state.atomically fun ref => do
    let state ← ref.get
    if ← admission.isCancelled then return .failed .cancelled
    let remaining ← match admission.deadlineMs with
      | none => pure 0
      | some deadline =>
          let now ← IO.monoMsNow
          if deadline ≤ now then return .failed .deadlineExceeded
          pure (deadline - now)
    if let some status := state.dead then return .failed (.failed status)
    if state.protocol.peerGoAwayLastStream?.isSome then
      return .failed (.failed
        (Status.error .unavailable "connection is shutting down (GOAWAY)"))
    unless peerStreamCapacityAvailable state do return .wait
    let metadata := requestMetadata connection path (options remaining)
    match ofHttp2 <| _root_.Http2.Connection.openStream state.protocol metadata with
    | .error status => pure (.failed (.failed status))
    | .ok (protocol, streamId, frames) =>
      -- Opening and encoding above are pure. Only commit the candidate
      -- protocol state and enqueue HEADERS while the owner is still active.
      let wire ← match ofHttp2 <| _root_.Http2.Frame.encodeBatch frames with
        | .error status => return .failed (.failed status)
        | .ok wire => pure wire
      -- Cancellation is sticky. If these sequential checks all pass, both
      -- tokens and the deadline were live at the first check, the admission
      -- point under the connection lock. Never nest the two token locks.
      if ← admission.isCancelled then return .failed .cancelled
      if let some deadline := admission.deadlineMs then
        if deadline ≤ (← IO.monoMsNow) then return .failed .deadlineExceeded
      let requestWrite ← enqueueBytesAcknowledged connection wire
      if let .error status := requestWrite then
        ref.set (failStateLocked state status)
        return .failed (.failed status)
      let remainingResponses := if admission.unaryResponse then some 1 else none
      ref.set { state with protocol, calls := state.calls.push { streamId, requestWrite, remainingResponses } }
      pure (.opened { connection, streamId })

private partial def startLoop (connection : Connection) (path : String)
    (options : Nat → CallOptions) (admission : Admission) : Async (Except StartError Call) := do
  match ← tryStart connection path options admission with
  | .opened call => pure (.ok call)
  | .failed error => pure (.error error)
  | .wait =>
      waitForCapacity connection admission
      startLoop connection path options admission

/-- Start a unary call within one absolute `IO.monoMsNow` budget. The options
builder receives only the remaining milliseconds at stream admission. The
two optional cancellation signals may be supplied in either order. -/
def startBefore (connection : Connection) (path : String) (deadlineMs : Nat)
    (cancellation : Option Grpc.Cancellation) (options : Nat → CallOptions)
    (owner : Option Grpc.Cancellation := none) : Async (Except StartError Call) := do
  let owner ← match owner, cancellation with
    | some token, some signal => do
        if ← token.same signal then pure none else pure owner
    | _, _ => pure owner
  startLoop connection path options {
    unaryResponse := true, deadlineMs := some deadlineMs, cancellation, owner }

private def startCall (connection : Connection) (path : String) (options : CallOptions)
    (unaryResponse : Bool) : Async (Except Status Call) := do
  pure <| (← startLoop connection path (fun _ => options) { unaryResponse }).mapError fun
    | .failed status => status
    | .cancelled => Status.cancelled "stream admission cancelled"
    | .deadlineExceeded => Deadline.exceededStatus

/-- Open a stream: send request HEADERS and register the call. The request
body is streamed afterwards with `Call.send` / `Call.closeSend`. When the peer
advertises a concurrent-stream limit, opening waits for capacity. -/
def start (connection : Connection) (path : String) (options : CallOptions := {}) :
    Async (Except Status Call) :=
  startCall connection path options false

namespace Call

private inductive SendStep where
  | wait (waiter : AsyncTask Unit)
  | sent (bytes : Nat)
  | failed (status : Status)

/-- The terminal status of a call whose server already finished: its failure,
or the decoded trailer status when the server completed the RPC early. -/
private def earlyTerminalStatus (record : CallRecord) : Status :=
  match record.failure with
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

private partial def sendChunks (call : Call) (payload : ByteArray) (offset : Nat) :
    Async (Except Status Unit) := do
  if offset >= payload.size then
    pure (.ok ())
  else
    let step ← call.connection.state.atomically (m := IO) do
      let state ← get
      match state.dead with
      | some status => pure (SendStep.failed status)
      | none =>
        match findCall? state.calls call.streamId with
        | none => pure (SendStep.failed (Status.internal "gRPC call is no longer active"))
        | some record =>
            if record.failure.isSome || record.trailers.isSome then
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
    | .failed status => pure (.error status)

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

/-- Half-close the request side (empty DATA frame with END_STREAM). -/
def closeSend (call : Call) : Async (Except Status Unit) := do
  withStreamRelease call do
    let state ← get
    match state.dead with
    | some status => pure (.error status)
    | none =>
      match findCall? state.calls call.streamId with
      | none => pure (.error (Status.internal "gRPC call is no longer active"))
      | some record =>
          match record.failure with
          | some status => pure (.error status)
          | none =>
              match _root_.Http2.Connection.stream? state.protocol call.streamId with
              | none => pure (.error
                  (Status.internal "gRPC HTTP/2 stream is no longer active"))
              | some stream =>
                  if !stream.phase.localOpen then
                    pure (.ok ())
                  else
                    sendDataLocked call state record ByteArray.empty true

private inductive RecvStep where
  | message (data : ByteArray)
  | done
  | wait (waiter : AsyncTask Unit)
  | failed (status : Status)

private partial def recvLoop (call : Call) : Async (Except Status (Option ByteArray)) := do
  let step ← call.connection.state.atomically do
    let state ← get
    match findCall? state.calls call.streamId with
    | none =>
        pure (RecvStep.failed (state.dead.getD (Status.internal "gRPC call is no longer active")))
    | some record =>
      match popInboundMessage? record with
      | some popped =>
          let data := popped.data
          let credit := popped.wireCredit
          let terminal := record.failure.isSome || record.trailers.isSome
          let record := popped.call
          if credit > 0 && !terminal then
            match ofHttp2 <| _root_.Http2.Connection.acknowledgeData
                state.protocol call.streamId credit with
            | .error status =>
                let record := failCallRecord status record
                set { state with calls := replaceCall state.calls record }
                pure (RecvStep.message data)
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
          match record.failure with
          | some status => pure (RecvStep.failed status)
          | none =>
              if record.trailers.isSome then
                pure RecvStep.done
              else
                match state.dead with
                  | some status => pure (RecvStep.failed status)
                  | none =>
                      let waiter ← call.connection.wakeup.wait
                      pure (RecvStep.wait waiter)
  match step with
  | .message data => pure (.ok (some data))
  | .done => pure (.ok none)
  | .wait waiter => do
      awaitWaiter waiter
      recvLoop call
  | .failed status => pure (.error status)

/-- Receive the next response message; `none` after the server's trailers.
Buffered messages are delivered before any failure is reported. -/
def recv? (call : Call) : Async (Except Status (Option ByteArray)) :=
  recvLoop call

private def okTrailers (record : CallRecord) : Bool :=
  record.trailers.any fun trailers => (Headers.statusFromTrailers trailers).toOption.any Status.isOk

/-- Observe the latest request ticket under the call lock. -/
private def pendingWrite? (record : CallRecord) : BaseIO (Option OutboundTicket) := do
  let .ok ticket := record.requestWrite | return none
  if ← ticket.completion.isResolved then return none
  return some ticket

private def pendingOkWrite? (record : CallRecord) : BaseIO (Option OutboundTicket) :=
  if okTrailers record then pendingWrite? record else pure none

private inductive FinishStep where
  | finished (headers : _root_.Http2.Headers) (trailers : _root_.Http2.Headers)
      (requestWrite : Except Status OutboundTicket)
  | failed (status : Status)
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
        pure (FinishStep.failed (state.dead.getD (Status.internal "gRPC call is no longer active")))
    | some record =>
        match record.failure with
        | some status =>
            set (← retireCallLocked call.connection state record)
            pure (FinishStep.failed status)
        | none =>
            match record.trailers with
            | some trailers =>
                if let some ticket ← pendingOkWrite? record then
                  set (← closeRequestLocked call.connection state call.streamId)
                  return FinishStep.waitWrite ticket
                set (← retireCallLocked call.connection state record)
                pure (FinishStep.finished record.headers trailers record.requestWrite)
            | none =>
                match state.dead with
                | some status =>
                    set (← retireCallLocked call.connection state record)
                    pure (FinishStep.failed status)
                | none =>
                    let waiter ← call.connection.wakeup.wait
                    pure (FinishStep.wait waiter)
  match step with
  | .finished headers trailers requestWrite =>
      let status ← match Headers.statusFromTrailers trailers with
        | .error failure => return .error failure
        | .ok status => pure status
      -- Peer rejection is authoritative. Only success depends on the writer,
      -- and waiting must never hold the connection lock.
      if status.isOk then
        let ticket ← match requestWrite with
          | .error failure => return .error failure
          | .ok ticket => pure ticket
        if let .error failure ← awaitOutboundTicket ticket then
          -- Reader teardown can settle pending tickets with a generic close.
          let dead ← call.connection.state.atomically do pure (← get).dead
          return .error (dead.getD failure)
      return .ok (status, headers, trailers)
  | .failed status => pure (.error status)
  | .wait waiter => do
      awaitWaiter waiter
      finish call
  | .waitWrite ticket => do
      -- Either the writer or cancellation settles this exact ticket. Recheck
      -- the call under the lock so a committed cancellation wins an ACK race.
      discard <| Async.ofTask ticket.completion.result?
      finish call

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

private def cancelActive (call : Call) (includePendingOk : Bool) : Async Bool := do
  let cancelled ← call.connection.state.atomically do
    let state ← get
    match findCall? state.calls call.streamId with
    | none => pure none
    | some record =>
        let writePending := (← pendingWrite? record).isSome
        match cancelActiveRecord? record includePendingOk writePending with
        | none => pure none
        | some record => do
          let state := { state with calls := replaceCall state.calls record }
          set (← closeRequestLocked call.connection state call.streamId)
          pure (some record)
  -- Resolving the ACK can resume finish, which takes the same mutex.
  if let some record := cancelled then retireRequestWrite call.connection record
  wake call.connection
  pure cancelled.isSome

/-- Cancel an active call, including a provisional OK awaiting its writer.
Completed calls and authoritative peer errors return `false`. -/
def cancelIfActive (call : Call) : Async Bool :=
  cancelActive call true

/-- Cancel the call locally and reset the stream on the server. -/
def cancel (call : Call) : Async Unit := do
  discard <| cancelIfActive call

end Call

private partial def collectResponses (call : Call) (out : Array ByteArray) :
    Async (Array ByteArray) := do
  match ← call.recv? with
  | .ok (some message) => collectResponses call (out.push message)
  | .ok none => pure out
  | .error _ => pure out

/-- Keep transport failures typed until the public wrapper chooses how to
report them. Converting a status to an IO user error loses its gRPC code. -/
private def callRawResult (connection : Connection) (path : String) (requests : Array ByteArray)
    (options : CallOptions) (unaryResponse : Bool := false) : Async (Except Status CallResult) := do
  let call ← match ← startCall connection path options unaryResponse with
    | .ok call => pure call
    | .error status => return .error status
  let mut sendFailure : Option Status := none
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
      return .ok { status }
  let messages ← collectResponses call #[]
  match ← call.finish with
  | .ok (status, headers, trailers) =>
      -- Peer rejection is authoritative, but early OK cannot turn a failed
      -- request transmission into a successful RPC.
      let status := if status.isOk then sendFailure.getD status else status
      pure (.ok { headers, trailers, messages, status })
  | .error status => pure (.error status)

/-- Issue one RPC with a fixed request-message list and collect the full
response. Works for unary, server-streaming, and batch client-streaming
shapes; transport-level failures throw, server statuses land in the result. -/
def callRaw (connection : Connection) (path : String) (requests : Array ByteArray)
    (options : CallOptions := {}) : Async CallResult := do
  ofStatus (← callRawResult connection path requests options)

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
    (options : CallOptions := {}) : Async CallResult :=
  callRaw connection path #[request] options

end Client
end Grpc
