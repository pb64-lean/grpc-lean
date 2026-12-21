module

public import Std.Sync.Mutex
public import Http2.Connection
public import Grpc.Http2.Grpc
public import Grpc.CallLifecycle
import Std.Data.HashMap

public section

namespace Grpc
namespace Http2
namespace Connection

open Std.Async
open Grpc.Internal (OneShot gatedTask)

private def ofHttp2 {α} (result : Except _root_.Http2.Error α) : Except Status α :=
  match result with
  | .ok value => .ok value
  | .error error => .error (Status.ofHttp2Error error)

/-- A failure crossing the gRPC/HTTP/2 connection-owner boundary.  Protocol
errors retain their exact RFC error code and scope; application failures remain
gRPC statuses and become INTERNAL_ERROR only when they terminate a connection. -/
inductive ProcessError where
  | http2 (error : _root_.Http2.Error)
  | application (status : Status)
  deriving Inhabited, Repr

namespace ProcessError

def errorCode : ProcessError → _root_.Http2.ErrorCode
  | .http2 error => error.code
  | .application _ => .internalError

def message : ProcessError → String
  | .http2 error => error.message
  | .application status => status.messageD

end ProcessError

private structure ScheduledDeadline where
  deadline : MonoInstantNs
  expire : IO Unit
  fail : IO Unit

private structure DeadlineSchedulerState where
  nextId : Nat := 0
  scheduled : Option MonoInstantNs := none
  registrations : Std.HashMap Nat ScheduledDeadline := {}
  wake : OneShot Unit
  failed : Bool := false

/-- One timer per connection, with one registration covering the entire
lifetime of each timed call, including waits for the body or send credit. -/
structure DeadlineScheduler where
  private state : Std.Mutex DeadlineSchedulerState
  private task : IO.Ref (Option (AsyncTask Unit))

namespace DeadlineScheduler

private def expireDue (scheduler : DeadlineScheduler) : IO Unit := do
  let now ← MonoInstantNs.now
  let expirations ← scheduler.state.atomically do
    let state ← get
    let due := state.registrations.valuesArray.filter fun item => item.deadline.expiredAt now
    let future := state.registrations.filter fun _ item => !item.deadline.expiredAt now
    let scheduled := future.fold (init := none) fun nearest _ item =>
      match nearest with
      | none => some item.deadline
      | some d => some (if d.nanos ≤ item.deadline.nanos then d else item.deadline)
    set { state with scheduled, registrations := future }
    pure due
  for expiration in expirations do
    try expiration.expire catch _ => expiration.fail

private def failAll (scheduler : DeadlineScheduler) : IO Unit := do
  let (pending, wake) ← scheduler.state.atomically do
    let state ← get
    set { state with scheduled := none, registrations := {}, failed := true }
    pure (state.registrations.valuesArray, state.wake)
  discard <| wake.resolve ()
  for item in pending do
    try item.fail catch _ => pure ()

private def loop (scheduler : DeadlineScheduler) : Async Unit := do
  repeat
    let (failed, deadline?, wake) ← scheduler.state.atomically do
      let state ← get
      pure (state.failed, state.scheduled, state.wake)
    if failed then return
    if (← Grpc.Internal.selectUntil wake.selector deadline?).isNone then
      expireDue scheduler

def new : BaseIO DeadlineScheduler := do
  let state ← Std.Mutex.new ({ wake := ← OneShot.new } : DeadlineSchedulerState)
  let scheduler : DeadlineScheduler := { state, task := ← IO.mkRef none }
  let task ← EAsync.toBaseIO (ε := IO.Error) do
    try loop scheduler catch _ => failAll scheduler
  scheduler.task.set (some task)
  pure scheduler

/-- Detach a wake under the scheduler lock. Delivery and all callbacks run
after unlocking. Leaving an earlier timer armed after release is harmless. -/
def register (scheduler : DeadlineScheduler) (deadline : MonoInstantNs)
    (expire fail : IO Unit) : IO (BaseIO Unit) := do
  let result ← scheduler.state.atomically do
    let state ← get
    if state.failed then return none
    let id := state.nextId
    let earlier := state.scheduled.all fun d => deadline.nanos < d.nanos
    let wake ← if earlier then OneShot.new else pure state.wake
    set { state with
      nextId := id + 1, wake
      scheduled := if earlier then some deadline else state.scheduled
      registrations := state.registrations.insert id { deadline, expire, fail } }
    pure (some (id, if earlier then some state.wake else none))
  let some (id, wake?) := result | fail; return pure ()
  if let some wake := wake? then discard <| wake.resolve ()
  pure do
    scheduler.state.atomically do
      modify fun state => { state with registrations := state.registrations.erase id }

def registrationCount (scheduler : DeadlineScheduler) : IO Nat :=
  scheduler.state.atomically do pure (← get).registrations.size

def shutdown (scheduler : DeadlineScheduler) : Async Unit := do
  failAll scheduler
  if let some task ← scheduler.task.get then Async.ofAsyncTask task

end DeadlineScheduler

namespace Authorization

/-- The managed request selected before running any header callbacks. -/
structure Context where
  streamId : Nat
  ticket : Nat
  registry : Registry
  entry : MethodEntry
  request : RequestContext

/-- Observations made together under the connection mutex at authorization
commit. Ticket equality prevents an old callback from authorizing a new owner. -/
structure CommitObservation where
  closing : Bool
  owned : Bool
  cancelled : Bool
  streamTicket : Option Nat
  metadata : Option _root_.Http2.Headers

@[expose] def CommitObservation.Allows (context : Context) (observation : CommitObservation) : Prop :=
  observation.closing = false ∧ observation.owned = true ∧ observation.cancelled = false ∧
    observation.streamTicket = some context.ticket ∧ observation.metadata = some context.request.metadata

instance (context : Context) (observation : CommitObservation) :
    Decidable (observation.Allows context) := by
  exact inferInstanceAs (Decidable (observation.closing = false ∧ observation.owned = true ∧
    observation.cancelled = false ∧ observation.streamTicket = some context.ticket ∧
    observation.metadata = some context.request.metadata))

/-- Production retains the accepted object and the guarded atomic commit
together. Arbitrary caller-created state is not a managed request origin. -/
structure Committed where
  context : Context
  acceptance : Registry.Authorization.Acceptance context.registry context.entry context.request
  observation : CommitObservation
  allowed : observation.Allows context

def commit? (context : Context)
    (acceptance : Registry.Authorization.Acceptance context.registry context.entry context.request)
    (observation : CommitObservation) : Option Committed :=
  if allowed : observation.Allows context then some ⟨context, acceptance, observation, allowed⟩
  else none

/-- A managed authorization commit proves the exact request context, selected handler,
and live ownership checks, independently of callback and OS termination. -/
theorem committed_authorized (committed : Committed) :
    committed.observation.Allows committed.context ∧
      ∃ trace resolved selected,
        Execution.Executes
          (Registry.Authorization.program committed.context.registry committed.context.entry
            committed.context.request) trace (.ok (.accept committed.acceptance.handler)) ∧
        committed.acceptance.handler =
          committed.context.registry.interceptHandler committed.context.entry selected ∧
        trace = [⟨.resolve committed.context.request, .ok resolved⟩,
          ⟨.authorize committed.context.request resolved, .ok (.accept selected)⟩] := by
  obtain ⟨trace, accepted⟩ := committed.acceptance.accepted
  obtain ⟨resolved, selected, handler, order⟩ := Registry.Authorization.acceptance_trace accepted
  exact ⟨committed.allowed, trace, resolved, selected, accepted, handler, order⟩

/-- The connection still owned the published call task at authorization
commit. Stream identifiers are not reused by the managed HTTP/2 driver. -/
structure Publication (committed : Committed) where
  closing : Bool
  ownsPublication : Bool
  allowed : closing = false ∧ ownsPublication = true

def publication? (committed : Committed) (closing owned : Bool) :
    Option (Publication committed) :=
  if allowed : closing = false ∧ owned = true then some ⟨closing, owned, allowed⟩ else none

/-- Admission observed after publication, before entering managed dispatch. -/
structure Admission (committed : Committed) where
  publication : Publication committed
  cancelled : Bool
  notCancelled : cancelled = false
  handler : Handler committed.context.entry.shape
  selected : handler = committed.acceptance.handler

inductive DispatchCommand (committed : Committed) where
  | awaitPublication
  | readCancelled
  | enter (admission : Admission committed)

@[expose] def DispatchCommand.Return (committed : Committed) : DispatchCommand committed → Type
  | .awaitPublication => Option (Publication committed)
  | .readCancelled => Bool
  | .enter _ => Unit

/-- The publication gate is itself executed before the managed handler code.
An absent publication or an observed cancellation never enters that code. -/
def dispatchProgram (committed : Committed) :
    Execution.Program (DispatchCommand committed) (DispatchCommand.Return committed) Unit :=
  .call .awaitPublication fun
    | none => .done ()
    | some publication => .call .readCancelled fun
        | true => .done ()
        | false => .call (.enter ⟨publication, false, rfl, committed.acceptance.handler, rfl⟩)
            fun _ => .done ()

/-- Handler code can be entered only after this exact authorized task was
published and its cancellation flag was read as false. This is a prefix
theorem: it does not assume that application code returns or terminates. -/
theorem dispatch_enter_requires_authorization {committed : Committed}
    {admission : Admission committed}
    {before : List (Execution.Event (DispatchCommand committed) (DispatchCommand.Return committed))}
    (invoked : Execution.Invokes (dispatchProgram committed) before (.enter admission)) :
    before = [⟨.awaitPublication, some admission.publication⟩, ⟨.readCancelled, false⟩] ∧
      admission.handler = committed.acceptance.handler ∧
      admission.publication.closing = false ∧ admission.publication.ownsPublication = true ∧
      committed.observation.Allows committed.context ∧
      ∃ trace, Execution.Executes
        (Registry.Authorization.program committed.context.registry committed.context.entry
          committed.context.request) trace (.ok (.accept committed.acceptance.handler)) := by
  cases invoked with
  | step invoked =>
      rename_i outcome
      cases outcome with
      | none => cases invoked
      | some observed =>
          cases invoked with
          | step invoked =>
              rename_i cancelled
              cases cancelled with
              | true => cases invoked
              | false =>
                  cases invoked with
                  | here =>
                      exact ⟨rfl, rfl, observed.allowed.1, observed.allowed.2,
                        committed.allowed, committed.acceptance.accepted⟩
                  | step invoked => cases invoked

-- Preserve dependent command return types under the pinned compiler.
set_option backward.do.legacy true in
private def runGated (committed : Committed) (publication : Publication committed)
    (action : Admission committed → GrpcM Unit) : GrpcM Unit :=
  (dispatchProgram committed).interpretWith (fun command => do
    match command with
    | .awaitPublication => pure (some publication)
    | .readCancelled => return ← committed.context.request.cancellation.isCancelled
    | .enter admission => action admission) (fun value _ => value)

/-- A body cannot supply a replacement policy, context or handler. -/
structure Invocation where
  committed : Committed
  admission : Admission committed
  preflight : Headers.RequestPreflight
  input : Registry.Input

def Invocation.entry (invocation : Invocation) : MethodEntry :=
  { invocation.committed.context.entry with
    handler := invocation.admission.handler, requestHeaderHandlerResolver := .registered }

def Invocation.request (invocation : Invocation) : RequestContext :=
  invocation.committed.context.request

def Invocation.run (invocation : Invocation) : GrpcM Registry.Response :=
  invocation.committed.context.registry.invoke invocation.request invocation.entry
    invocation.preflight invocation.input

/-- Every invocation accepted by the production dispatch runner carries its
exact authorized handler and request, successful commit, and live admission. -/
theorem Invocation.authorized (invocation : Invocation) :
    invocation.entry = invocation.committed.acceptance.selectedEntry ∧
    invocation.request = invocation.committed.context.request ∧
    invocation.committed.observation.Allows invocation.committed.context ∧
    invocation.admission.publication.closing = false ∧
    invocation.admission.publication.ownsPublication = true ∧
    invocation.admission.cancelled = false ∧
    ∃ trace, Execution.Executes
      (Registry.Authorization.program invocation.committed.context.registry
        invocation.committed.context.entry invocation.request)
      trace (.ok (.accept invocation.admission.handler)) := by
  have selected := invocation.admission.selected
  refine ⟨?_, rfl, invocation.committed.allowed,
    invocation.admission.publication.allowed.1, invocation.admission.publication.allowed.2,
    invocation.admission.notCancelled, ?_⟩
  · simp [Invocation.entry, Registry.Authorization.Acceptance.selectedEntry, selected]
  · simpa [Invocation.request, selected] using invocation.committed.acceptance.accepted

end Authorization

structure StreamState where
  streamId : Nat
  /-- Bounded undecoded bytes while awaiting effectful authorization, then
  the framed body for unary and server-streaming methods. -/
  body : ByteArray := ByteArray.empty
  /-- Incremental framing validator for the retained aggregate body. Completed
  messages stay in `body`; only the residual prefix/payload is retained here. -/
  decodeState : Message.DecodeState := {}
  /-- Size of the normalized identity-framed body represented by complete
  messages already retained in `body`. This bounds gzip expansion before an
  aggregate handler is allowed to run. -/
  retainedDecodedBytes : Nat := 0
  peerEnded : Bool := false
  requestMetadata : Option _root_.Http2.Headers := none
  /-- Validated header facts parsed once when END_HEADERS completed. -/
  requestPreflight : Option Headers.RequestPreflight := none
  /-- Managed allocation identity; caller-constructed states carry no managed-origin claim. -/
  authorizationTicket : Option Nat := none
  authorization : Option Authorization.Committed := none
  /-- Monotonic arrival time of the frame that completed the header block. -/
  endHeadersReceivedAt : Option MonoInstantNs := none
  /-- Absolute request deadline captured when END_HEADERS was received. -/
  deadline : Option MonoInstantNs := none
  deriving Inhabited

structure ActiveRequestStream where
  streamId : Nat
  producer : MessageStream.Producer ByteArray
  decodeState : Message.DecodeState := {}
  usesGzip : Bool := false
  /-- Wire size of each decoded-but-unconsumed message; the matching stream
  WINDOW_UPDATE is granted only when the handler consumes the message. -/
  pendingRequestCredits : Array Nat := #[]
  /-- Normalized identity-framed bytes retained by the producer queue. Kept
  parallel to `pendingRequestCredits` so consumption releases both budgets. -/
  pendingRequestDecodedBytes : Array Nat := #[]
  retainedDecodedBytes : Nat := 0

private abbrev CancelRef := IO.Ref (Option (Async Unit))

/-- Owned capabilities shared by the published task and the external cleanup
path. All user callbacks are taken once and run outside the state mutex. -/
private structure Call where
  ticket : CallLifecycle.Ticket
  owner : Cancellation
  release : Option (IO.Ref (Option (BaseIO Unit)))
  requestCancel : Option CancelRef
  responseCancel : Option CancelRef
  body : Option (IO.Promise (Option ByteArray))

structure ActiveDispatch where
  private call : Call
  lifecycle : CallLifecycle.State
  task : AsyncTask Unit
  /-- Allocated only when final trailers must wait for earlier DATA. -/
  private outputReady : Option (IO.Promise Unit) := none

def ActiveDispatch.streamId (dispatch : ActiveDispatch) := dispatch.lifecycle.ticket.streamId

/-- A fenced call remains owned until its exact task and all cleanup finish. -/
structure RetiringCall where
  dispatch : ActiveDispatch
  task : AsyncTask Unit

/-- Advertised per-stream receive window (`SETTINGS_INITIAL_WINDOW_SIZE`): the
default 4 MiB gRPC message limit, its 5-byte frame prefix, and a 64 KiB margin.
A whole maximum-size message must fit inside one stream window, because
credit-on-consume flow control only replenishes the stream window once the
handler has consumed a *complete* message; see
`defaultStreamWindow_admits_max_message` for the deadlock-freedom argument. -/
@[expose] def defaultStreamWindow : Nat := 4194304 + 5 + 65536

/-- Upper bound on buffered application DATA awaiting peer flow-control credit.
It admits one maximum-size default message together with its gRPC wire prefix. -/
def maxPendingOutboundBytes : Nat :=
  Message.prefixLength + Message.defaultMaxDecompressedSize

/-- One application output transition waiting to be committed by the HTTP/2
state machine.  Header compression, frame splitting, stream phases, and flow
control remain exclusively in `Http2.Connection.State`. -/
inductive OutboundCommand where
  | headers (streamId : Nat) (fields : _root_.Http2.Headers) (endStream : Bool)
  | data (streamId : Nat) (bytes : ByteArray) (endStream : Bool)
  | reset (streamId : Nat) (code : _root_.Http2.ErrorCode)
  deriving Inhabited

namespace OutboundCommand

def streamId : OutboundCommand → Nat
  | .headers streamId _ _ | .data streamId _ _ | .reset streamId _ => streamId

def bufferedBytes : OutboundCommand → Nat
  | .headers _ _ _ | .reset _ _ => 0
  | .data _ bytes _ => bytes.size

end OutboundCommand

/-- Per-stream semantic output.  Commands remain ordered within a stream;
the outer array is a round-robin scheduler cursor across streams. -/
structure PendingResponseQueue where
  streamId : Nat
  commands : Array OutboundCommand := #[]
  outcome : CallLifecycle.Outcome := .success

/-- Reset streams no longer count toward the peer's HTTP/2 concurrency
limit. The local owner limit also covers their outstanding cleanup. -/
def callOwnerLimit (maxStreams configured : Option Nat) : Nat :=
  configured.getD (max 1 (2 * maxStreams.getD 100))

structure State where
  /-- The complete RFC 9113 connection state.  The surrounding fields own
  only gRPC request/handler lifecycle and application buffering. -/
  protocol : _root_.Http2.Connection.State := Id.run do
    let protocol := _root_.Http2.Connection.initial .server {
      initialWindowSize := defaultStreamWindow
    }
    pure {
      protocol with
      hpackEncode := _root_.Http2.Hpack.withoutDynamicTable protocol.hpackEncode
    }
  /-- Sticky once forced connection teardown has selected cancellation.  Work
  prepared before that selection must not publish a new handler afterward. -/
  closing : Bool := false
  /-- A terminal non-NO_ERROR GOAWAY has been elected for this connection.
  Graceful GOAWAY does not set this bit, so one later fatal GOAWAY may tighten
  the reason while retaining a non-increasing last-stream identifier. -/
  terminalGoAwaySent : Bool := false
  /-- Per-stream ordered gRPC response operations not yet admitted by peer
  flow-control. These are semantic operations rather than pre-encoded frames. -/
  pendingResponses : Array PendingResponseQueue := #[]
  /-- Each nonempty batch reserves the next writer position when the
  protocol transition that generated it is committed. -/
  writerTail : Task (Option (Except Status Unit)) := Task.pure (some (.ok ()))
  pendingWrites : Nat := 0
  /-- Installed with graceful GOAWAY. The final draining transition takes
  this callback under the mutex and wakes the socket reader after unlock. -/
  onDrain : Option (BaseIO Unit) := none
  /-- Connection-wide retained DATA budget, normally one configured maximum
  response message plus its gRPC prefix. -/
  maxPendingResponseBytes : Nat := maxPendingOutboundBytes
  streams : Array StreamState := #[]
  activeRequestStreams : Array ActiveRequestStream := #[]
  maxCallOwners : Nat := callOwnerLimit none none
  /-- Reservations held across inline authentication, outside the mutex. -/
  startingCalls : Nat := 0
  activeDispatches : Array ActiveDispatch := #[]
  retiringCalls : Array RetiringCall := #[]
  /-- Logical task creations, independent of scheduler continuations. -/
  callTasksStarted : Nat := 0
  retiringTasksStarted : Nat := 0
  /-- Monotonic allocation counter within a managed connection. -/
  nextAuthorizationTicket : Nat := 0
  pendingKeepalivePing : Option ByteArray := none
  /-- Direct state-machine users acquire this lazily on the first timed request. -/
  deadlineScheduler : Option DeadlineScheduler := none
  deriving Inhabited

def State.callOwnerCount (state : State) : Nat :=
  state.startingCalls + state.activeDispatches.size + state.retiringCalls.size

def initialState (maxConcurrentStreams : Option Nat := none)
    (maxHeaderListSize : Option Nat := none)
    (initialWindowSize : Nat := defaultStreamWindow)
    (maxCallOwners : Option Nat := none) : State :=
  let protocol := _root_.Http2.Connection.initial .server {
      maxConcurrentStreams := maxConcurrentStreams,
      initialWindowSize := initialWindowSize,
      maxHeaderListSize := maxHeaderListSize
    }
  {
    (default : State) with
    maxCallOwners := callOwnerLimit maxConcurrentStreams maxCallOwners
    protocol := {
      protocol with
      hpackEncode := _root_.Http2.Hpack.withoutDynamicTable protocol.hpackEncode
    }
  }

def isDrainedAfterOutboundGoAway (state : State) : Bool :=
  match state.protocol.localGoAwayLastStream? with
  | none => false
  | some _ =>
      state.protocol.streams.all (fun stream => stream.phase == .closed)
        && state.streams.isEmpty
        && state.activeRequestStreams.isEmpty
        && state.callOwnerCount == 0
        && state.pendingResponses.isEmpty
        && state.pendingWrites == 0

/-- Check for drain at the same point that releases or transfers ownership.
A batch always reserves its writer position before this check, so GOAWAY
and the final response enter the FIFO before the reader can stop. -/
@[inline] private def withDrainCheck [Monad m] [MonadLiftT BaseIO m]
    [MonadLiftT (ST IO.RealWorld) m] [MonadFinally m]
    (mutex : Std.Mutex State) (transition : Std.AtomicT State m α) : m α := do
  let (result, wake?) ← mutex.atomically do
    let result ← transition
    let state ← get
    if state.onDrain.isSome && isDrainedAfterOutboundGoAway state then
      set { state with onDrain := none }
      return (result, state.onDrain)
    return (result, none)
  if let some wake := wake? then wake
  return result

private def findStream? (streams : Array StreamState) (streamId : Nat) : Option StreamState :=
  streams.find? (fun stream => stream.streamId == streamId)

/-- Allocation-building stream-removal specification.  The executable path
below is compared against this definition over empty, absent, duplicate, and
ordered targets. -/
private def removeStreamReference (streams : Array StreamState) (streamId : Nat) : Array StreamState :=
  streams.filter (fun stream => stream.streamId != streamId)

/-- Consuming order-preserving filter specialized to stream ids.  `eraseIdx`
back-shifts and pops in place when the array is uniquely owned.  Continuing at
the same index after an erase removes adjacent and non-adjacent duplicates, so
this retains the reference filter's behavior without relying on `WellFormed`'s
stream-id uniqueness.  Each step either retains or erases one original entry,
which makes the original array size sufficient structural recursion fuel. -/
private def removeStreamErasingFrom :
    Nat → Array StreamState → Nat → Nat → Array StreamState
  | 0, streams, _, _ => streams
  | fuel + 1, streams, streamId, index =>
      if h : index < streams.size then
        if streams[index].streamId == streamId then
          removeStreamErasingFrom fuel (streams.eraseIdx index h) streamId index
        else
          removeStreamErasingFrom fuel streams streamId (index + 1)
      else
        streams

def removeStreamErasing (streams : Array StreamState) (streamId : Nat) : Array StreamState :=
  removeStreamErasingFrom streams.size streams streamId 0

/-- Remove every state for `streamId` without reordering retained streams.
The logical definition remains `Array.filter`; generated code uses the
consuming erase implementation. -/
@[implemented_by removeStreamErasing]
def removeStream (streams : Array StreamState) (streamId : Nat) : Array StreamState :=
  removeStreamReference streams streamId

private def replaceStream (streams : Array StreamState) (stream : StreamState) : Array StreamState :=
  (removeStream streams stream.streamId).push stream

private def active? (state : State) (ticket : CallLifecycle.Ticket) : Option ActiveDispatch :=
  state.activeDispatches.find? fun d => d.lifecycle.ticket == ticket

/-- Each live ticket has one owner. Update just its slot at each frame
reservation, preserving the order of the other active calls. -/
private def replaceActive (state : State) (dispatch : ActiveDispatch) : State :=
  match state.activeDispatches.findIdx? (·.lifecycle.ticket == dispatch.lifecycle.ticket) with
  | none => state
  | some i => { state with activeDispatches := state.activeDispatches.setIfInBounds i dispatch }

private def removeActive (state : State) (ticket : CallLifecycle.Ticket) : State :=
  { state with activeDispatches := state.activeDispatches.filter (·.lifecycle.ticket != ticket) }

private def findActiveRequestStream? (streams : Array ActiveRequestStream) (streamId : Nat) :
    Option ActiveRequestStream :=
  streams.find? (fun stream => stream.streamId == streamId)

private def removeActiveRequestStream (streams : Array ActiveRequestStream) (streamId : Nat) :
    Array ActiveRequestStream :=
  streams.filter (fun stream => stream.streamId != streamId)

private def replaceActiveRequestStream (streams : Array ActiveRequestStream)
    (stream : ActiveRequestStream) : Array ActiveRequestStream :=
  (removeActiveRequestStream streams stream.streamId).push stream

/-- HTTP/2 commits a whole chunk before gRPC handles its events. A later reset
can invalidate a queue before an earlier event checks the budget or flushes it. -/
private def nextResponse? (state : State) (queue : PendingResponseQueue) :
    Option OutboundCommand := do
  let command ← queue.commands[0]?
  let stream ← _root_.Http2.Connection.stream? state.protocol queue.streamId
  match command with
  -- A rejection can still reset an unfinished upload after sending END_STREAM.
  | .reset .. => guard (stream.phase.localOpen || stream.phase.remoteOpen)
  | _ => guard stream.phase.localOpen
  return command

private def pendingResponseBytes (state : State) : Nat :=
  state.pendingResponses.foldl (fun total queue =>
    if (nextResponse? state queue).isNone then total else
      queue.commands.foldl (fun n command => n + command.bufferedBytes) total) 0

private def removePendingResponsesForStream (queues : Array PendingResponseQueue)
    (streamId : Nat) : Array PendingResponseQueue :=
  queues.filter (fun queue => queue.streamId != streamId)

private def enqueueResponse (queues : Array PendingResponseQueue)
    (outcome : CallLifecycle.Outcome) (command : OutboundCommand) : Array PendingResponseQueue :=
  if queues.any (·.streamId == command.streamId) then
    queues.map fun queue =>
      if queue.streamId == command.streamId then
        { queue with outcome, commands := queue.commands.push command }
      else
        queue
  else
    queues.push { streamId := command.streamId, outcome, commands := #[command] }

private def enqueueResponses (queues : Array PendingResponseQueue)
    (commands : Array OutboundCommand) (outcome : CallLifecycle.Outcome) : Array PendingResponseQueue :=
  commands.foldl (fun acc => enqueueResponse acc outcome) queues

private def replaceQueueHead (queue : PendingResponseQueue)
    (command? : Option OutboundCommand) : PendingResponseQueue :=
  let rest := queue.commands.extract 1 queue.commands.size
  { queue with commands := command?.map (#[·] ++ rest) |>.getD rest }

private def rotateResponseQueue (queues : Array PendingResponseQueue)
    (queue : PendingResponseQueue) : Array PendingResponseQueue :=
  let rest := queues.extract 1 queues.size
  if queue.commands.isEmpty then rest else rest.push queue

/-- HTTP/2 commits the whole chunk before returning events. A later frame
may already have closed the stream and pruned its protocol record. -/
private def protocolStreamClosed (state : State) (streamId : Nat) : Bool :=
  match _root_.Http2.Connection.stream? state.protocol streamId with
  | some stream => stream.phase == .closed
  | none => true

private abbrev Frames := Array _root_.Http2.Frame
private abbrev Emit := Frames → IO Unit

private def reserveCommand (state : State) (command : OutboundCommand) (credit : Nat) :
    Except Status (State × Frames × Option OutboundCommand) := do
  let (protocol, frames, remainder) ← match command with
    | .headers streamId fields endStream => do
        let (protocol, frames) ← ofHttp2 <|
          _root_.Http2.Connection.sendHeaders state.protocol streamId fields endStream
        pure (protocol, frames, none)
    | .data streamId bytes endStream => do
        let sendSize := Nat.min bytes.size credit
        let final := sendSize == bytes.size
        let chunk := if final then bytes else bytes.extract 0 sendSize
        let (protocol, frames) ← ofHttp2 <|
          _root_.Http2.Connection.sendData state.protocol streamId chunk (endStream && final)
        let remainder := if final then none else
          some (OutboundCommand.data streamId (bytes.extract sendSize bytes.size) endStream)
        pure (protocol, frames, remainder)
    | .reset streamId code => do
        let (protocol, reset?) ← ofHttp2 <|
          _root_.Http2.Connection.resetStream state.protocol streamId code
        pure (protocol, reset?.toArray, none)
  return ({ state with protocol }, frames, remainder)

/-- Only immediate headers and resets bypass the DATA scheduler. -/
private def reserveControl (state : State) (commands : Array OutboundCommand) :
    Except Status (State × Frames) := do
  let mut state := state
  let mut frames := #[]
  for command in commands do
    if let .data .. := command then
      throw (Status.internal "flow-controlled DATA requires a reservation")
    if (nextResponse? state { streamId := command.streamId, commands := #[command] }).isSome then
      let (next, batch, _) ← reserveCommand state command 0
      state := next
      frames := frames ++ batch
  return (state, frames)

/-- Commit a transition and reserve its writer position under the same lock.
Only the producer at the head calls the transport, outside the state mutex
because a failed enqueue can synchronously cancel the connection. Each producer
waits for its own admission, so there is no unbounded intermediate byte queue.
A lost batch invalidates the HPACK and flow-control state of every successor. -/
private def commitWithFrames {ε α : Type} (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame → IO Unit) (frames : α → Array _root_.Http2.Frame)
    (commit : Std.AtomicT State IO (Except ε α)) (afterCommit : α → IO Unit := fun _ => pure ()) :
    Async (Except ε (α × Except Status Unit)) := do
  let prepared ← withDrainCheck (m := IO) stateMutex do
    match ← commit with
    | .error error => pure (Except.error error)
    | .ok value =>
        let batch := frames value
        if batch.isEmpty then return Except.ok (value, none)
        let state ← get
        let admitted ← IO.Promise.new
        set { state with writerTail := admitted.result?, pendingWrites := state.pendingWrites + 1 }
        pure (Except.ok (value, some (batch, state.writerTail, admitted)))
  match prepared with
  | .error error => pure (.error error)
  | .ok (value, none) => afterCommit value; pure (.ok (value, .ok ()))
  | .ok (value, some (batch, previous, admitted)) =>
      afterCommit value
      -- Only wrap the result inline. A waiting producer still resumes on
      -- its own worker, outside the previous producer's completion callback.
      let prior ← if ← IO.hasFinished previous then pure previous.get
        else Async.ofAsyncTask (previous.map (sync := true) Except.ok)
      let outcome : Except Status Unit ← match prior with
        | none => pure (.error (Status.internal "HTTP/2 writer admission abandoned"))
        | some (.error status) => pure (.error status)
        | some (.ok ()) =>
            try
              emit batch
              pure (.ok ())
            catch err =>
              pure (.error (Status.ofIOError err))
      withDrainCheck (m := IO) stateMutex do
        modify fun state =>
          let state := { state with pendingWrites := state.pendingWrites - 1 }
          match outcome with
          | .ok () => state
          | .error _ => { state with closing := true, pendingResponses := #[] }
      admitted.resolve outcome
      pure (.ok (value, outcome))

/-- Send a batch produced by a connection-state transition in commit order.
The emitter admits to the transport FIFO and does not wait on socket IO. -/
def commitFramesAsync (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame → IO Unit)
    (commit : Std.AtomicT State IO (Except Status (Array _root_.Http2.Frame))) :
    Async (Except Status Unit) := do
  match ← commitWithFrames stateMutex emit id commit with
  | .error status => pure (.error status)
  | .ok (_, outcome) => pure outcome


/-- IO boundary for synchronous control-plane callers only. -/
def commitFrames (stateMutex : Std.Mutex State) (emit : Array _root_.Http2.Frame → IO Unit)
    (commit : Std.AtomicT State IO (Except Status (Array _root_.Http2.Frame))) : IO (Except Status Unit) :=
  (commitFramesAsync stateMutex emit commit).block

structure RequestStreamFeed where
  producer : MessageStream.Producer ByteArray
  messages : Array ByteArray := #[]
  error : Option Status := none
  close : Bool := false

private def retainedDecodedRequestLimit (registry : Registry) : Nat :=
  Message.prefixLength +
    registry.maxReceiveMessageSize.getD Message.defaultMaxDecompressedSize

private def decodeActiveRequestBytes (registry : Registry) (active : ActiveRequestStream)
    (bytes : ByteArray) (endStream : Bool) :
    Except Status (ActiveRequestStream × Array ByteArray × Bool) := do
  let decoded ← Message.decodeChunkWithLimit registry.maxReceiveMessageSize
    active.decodeState bytes
  let retainedLimit := retainedDecodedRequestLimit registry
  let maxMessageSize :=
    registry.maxReceiveMessageSize.getD Message.defaultMaxDecompressedSize
  let mut messages : Array ByteArray := #[]
  let mut decodedSizes : Array Nat := #[]
  let mut retainedDecodedBytes := active.retainedDecodedBytes
  -- Decompress and admit one message at a time. Building the whole decoded
  -- batch before checking its total would let a tiny compressed DATA frame
  -- transiently allocate many maximum-sized messages.
  for message in decoded.messages do
    let decompressed ← Message.decompress active.usesGzip maxMessageSize message
    let decodedSize := Message.prefixLength + decompressed.data.size
    if retainedDecodedBytes + decodedSize > retainedLimit then
      throw (Status.resourceExhausted
        s!"gRPC streaming request exceeds retained decoded-byte limit {retainedLimit}")
    retainedDecodedBytes := retainedDecodedBytes + decodedSize
    messages := messages.push decompressed.data
    decodedSizes := decodedSizes.push decodedSize
  if endStream && !decoded.buffered.isEmpty then
    throw (Status.internal "incomplete gRPC message")
  let active := {
    active with
    decodeState := { buffered := decoded.buffered },
    pendingRequestCredits := active.pendingRequestCredits.append
      (decoded.messages.map fun message => Message.prefixLength + message.data.size),
    pendingRequestDecodedBytes := active.pendingRequestDecodedBytes.append decodedSizes,
    retainedDecodedBytes := retainedDecodedBytes
  }
  pure (active, messages, endStream)

private def responseHeaders (gzip : Bool) (metadata : _root_.Http2.Headers) :
    _root_.Http2.Headers :=
  let base := if gzip then
      Headers.responseHeaders.insert "grpc-encoding" Headers.gzipEncoding
    else
      Headers.responseHeaders
  _root_.Http2.Headers.append base metadata

private def terminalHeaders (status : Status) (metadata trailers : _root_.Http2.Headers) :
    _root_.Http2.Headers :=
  _root_.Http2.Headers.append
    (_root_.Http2.Headers.append Headers.responseHeaders metadata)
    (Headers.trailers status trailers)

private def unaryResponseCommands (streamId : Nat) (response : UnaryResponse)
    (gzip : Bool := false) : Except Status (Array OutboundCommand) := do
  if !response.status.isOk then
    pure #[.headers streamId (terminalHeaders response.status response.metadata response.trailers) true]
  else
    let message ← Message.encode
      (if gzip then Message.gzipped response.data else { data := response.data })
    pure #[
      .headers streamId (responseHeaders gzip response.metadata) false,
      .data streamId message false,
      .headers streamId (Headers.trailers response.status response.trailers) true
    ]

private def httpStatusCommands (streamId : Nat) (statusCode : String) : Array OutboundCommand :=
  #[.headers streamId (_root_.Http2.Headers.empty.insert ":status" statusCode) true]

private def sendControl (mutex : Std.Mutex State) (emit : Emit)
    (commands : Array OutboundCommand) : Async (Except Status Unit) :=
  commitFramesAsync mutex emit do
    let state ← get
    if state.closing then return .ok #[]
    match reserveControl state commands with
    | .error status => return .error status
    | .ok (state, frames) => set state; return .ok frames

private def clearStream (state : State) (id : Nat) : State :=
  { state with
    streams := removeStream state.streams id
    activeRequestStreams := removeActiveRequestStream state.activeRequestStreams id
    pendingResponses := removePendingResponsesForStream state.pendingResponses id }

private def Call.releaseTimer (call : Call) : BaseIO Unit := do
  if let some ref := call.release then
    if let some release ← ref.swap none then release

private def cancelOnce (ref : Option CancelRef) : Async Unit := do
  let some ref := ref | return
  if let some cancel ← ref.swap none then
    try cancel catch _ => pure ()

private def Call.cancelStreams (call : Call) : Async Unit := do
  cancelOnce call.requestCancel
  cancelOnce call.responseCancel

private def joinTask (task : AsyncTask Unit) : Async Unit := do
  try Async.ofAsyncTask task catch _ => pure ()

private def advance (dispatch : ActiveDispatch) (now : MonoInstantNs)
    (command : CallLifecycle.Command) (onExpiry : CallLifecycle.Cleanup := .self) :
    ActiveDispatch × CallLifecycle.Action :=
  let transition := CallLifecycle.step dispatch.lifecycle
    { ticket := dispatch.call.ticket, now, command, onExpiry }
  ({ dispatch with lifecycle := transition.state }, transition.action)

/-- Compute the deadline disposition from the last *reserved* byte. An
unadmitted queue can be dropped. A partially reserved gRPC message must
end with a reset, and a settled call cannot publish another terminal. -/
private def reserveDeadline (state : State) (dispatch : ActiveDispatch) (now : MonoInstantNs) :
    Except Status (State × ActiveDispatch × Frames) := do
  let output := dispatch.lifecycle.phase
  let (dispatch, action) := advance dispatch now .emitDeadline
  let id := dispatch.streamId
  if state.closing || protocolStreamClosed state id then return (state, dispatch, #[])
  let command ← match action with
    | .publish .reset => pure (OutboundCommand.reset id .cancel)
    | .publish .deadlineExceeded =>
        let fields := match output with
          | .expiring .unopened _ => terminalHeaders Deadline.exceededStatus {} {}
          | _ => Headers.trailers Deadline.exceededStatus
        pure (.headers id fields true)
    | _ => return (state, dispatch, #[])
  let (state, frames) ← reserveControl (clearStream state id) #[command]
  return (state, dispatch, frames)

private def replaceRetiring (state : State) (dispatch : ActiveDispatch) : State :=
  { state with retiringCalls := state.retiringCalls.map fun r =>
      if r.dispatch.call.ticket == dispatch.call.ticket then { r with dispatch } else r }

private def retiring? (state : State) (ticket : CallLifecycle.Ticket) : Option RetiringCall :=
  state.retiringCalls.find? (·.dispatch.call.ticket == ticket)

private def emitExpiry (mutex : Std.Mutex State) (emit : Emit) (dispatch : ActiveDispatch) :
    Async Unit := do
  let call := dispatch.call
  if dispatch.lifecycle.phase.reason? == some .deadline then
    discard <| commitFramesAsync mutex emit do
      let state ← get
      let some current := retiring? state call.ticket | return .ok #[]
      match reserveDeadline state current.dispatch (← MonoInstantNs.now) with
      | .ok (state, updated, frames) => set (replaceRetiring state updated); return .ok frames
      | .error status =>
          let (updated, _) := advance current.dispatch (← MonoInstantNs.now) (.cancel .cancelled)
          set (replaceRetiring state updated)
          return .error status

/-- An external winner retains the exact application task even if deadline
emission fails. Remove the retirement record only after joining it. -/
private def retireCall (mutex : Std.Mutex State) (emit : Emit) (dispatch : ActiveDispatch) :
    Async Unit := do
  let call := dispatch.call
  try emitExpiry mutex emit dispatch catch _ => pure ()
  call.cancelStreams
  joinTask dispatch.task
  -- Authorization and handlers can install a stream after the initial take.
  call.cancelStreams
  withDrainCheck (m := IO) mutex do
    let state ← get
    let some current := retiring? state call.ticket | return
    -- If emission itself failed before settlement, revoke its remaining
    -- publication right. A committed terminal is already immutable.
    let now ← MonoInstantNs.now
    let (settled, _) := advance current.dispatch now (.cancel .cancelled)
    let (_, action) := advance settled now .joined
    if action == .release then
      set { state with
        retiringCalls := state.retiringCalls.filter (·.dispatch.call.ticket != call.ticket) }

/-- The closure is the second half of the handoff. Never run it while
holding a connection, scheduler, or cancellation mutex. -/
private def fenceLocked (mutex : Std.Mutex State) (emit : Emit)
    (ticket : CallLifecycle.Ticket) (reason : CancellationReason) :
    Std.AtomicT State IO (IO Unit) := do
  let state ← get
  let now ← MonoInstantNs.now
  let some active := active? state ticket
    | if let some current := retiring? state ticket then
        let (dispatch, _) := advance current.dispatch now (.cancel reason)
        set (replaceRetiring state dispatch)
      return pure ()
  let (dispatch, action) := advance active now (.cancel reason)
  let .fence reason := action
    | set (replaceActive state dispatch)
      return pure ()
  let (gate, task) ← gatedTask (α := Unit) fun _ => retireCall mutex emit dispatch
  let state := clearStream (removeActive state ticket) ticket.streamId
  set { state with
    retiringCalls := state.retiringCalls.push { dispatch, task }
    retiringTasksStarted := state.retiringTasksStarted + 1 }
  return do
    dispatch.call.releaseTimer
    discard <| dispatch.call.owner.cancelWith reason
    if let some body := dispatch.call.body then body.resolve none
    if let some ready := dispatch.outputReady then ready.resolve ()
    gate.resolve ()

private def fence (mutex : Std.Mutex State) (emit : Emit) (ticket : CallLifecycle.Ticket)
    (reason : CancellationReason) : IO Unit := do
  let wake ← mutex.atomically (fenceLocked mutex emit ticket reason)
  wake

def signalCancelActiveShared (mutex : Std.Mutex State)
    (reason : CancellationReason := .disconnected) : IO Unit := do
  let wakes ← mutex.atomically do
    let state ← get
    set { state with closing := true }
    let mut wakes := #[]
    for retiring in state.retiringCalls do
      discard <| fenceLocked mutex (fun _ => pure ()) retiring.dispatch.call.ticket reason
    for dispatch in state.activeDispatches do
      let wake ← fenceLocked mutex (fun _ => pure ()) dispatch.call.ticket reason
      wakes := wakes.push wake
    return wakes
  for wake in wakes do wake

/-- Closing prevents new publications. All unsettled call tasks have now
moved to retiringCalls. A self-settled task can still be awaiting the FIFO. -/
def cancelActiveSharedOwned (mutex : Std.Mutex State)
    (reason : CancellationReason := .disconnected) : Async State := do
  signalCancelActiveShared mutex reason
  let state ← mutex.atomically get
  if let some scheduler := state.deadlineScheduler then scheduler.shutdown
  for dispatch in state.activeDispatches do joinTask dispatch.task
  for retiring in state.retiringCalls do
    joinTask retiring.task
    -- Retain the exact application handle independently of helper success.
    joinTask retiring.dispatch.task
  withDrainCheck (m := IO) mutex do
    modify fun s => { s with
      deadlineScheduler := none, streams := #[],
      activeRequestStreams := #[], pendingResponses := #[] }
    get

private structure Flush where
  state : State
  frames : Frames := #[]
  completed : Array ActiveDispatch := #[]
  expired : Array CallLifecycle.Ticket := #[]

/-- Fair across streams, ordered within a stream. Check time and advance the
kernel at each HTTP/2 reservation. In particular, queuing DATA at zero credit
does not move the output cursor, and cannot yet commit the trailers behind it.
Expired tickets are fenced by the caller in this same critical section. -/
private partial def flushResponses (batch : Flush) (now : MonoInstantNs) (blocked : Nat := 0) :
    Except Status Flush := do
  let state := batch.state
  let some queue := state.pendingResponses[0]? | return batch
  let dropHead := { state with
    pendingResponses := state.pendingResponses.extract 1 state.pendingResponses.size }
  let some command := nextResponse? state queue
    | return ← flushResponses { batch with state := dropHead } now
  let some dispatch := state.activeDispatches.find? (·.streamId == queue.streamId)
    | return ← flushResponses { batch with state := dropHead } now
  if dispatch.lifecycle.expiredAt now then
    return ← flushResponses { batch with
      state := dropHead, expired := batch.expired.push dispatch.call.ticket } now
  let credit := if command.bufferedBytes == 0 then 0 else
    (_root_.Http2.Connection.outboundCredit? state.protocol queue.streamId).getD 0
  if command.bufferedBytes > 0 && credit == 0 then
    let state := { state with pendingResponses := rotateResponseQueue state.pendingResponses queue }
    if blocked + 1 >= state.pendingResponses.size then return { batch with state }
    return ← flushResponses { batch with state } now (blocked + 1)
  let event ← match command with
    | .headers _ _ false => pure CallLifecycle.Command.headers
    | .headers _ _ true => pure (.finish queue.outcome)
    | .data _ bytes _ => pure (.data (bytes.size ≤ credit))
    | .reset .. => throw (Status.internal "unexpected queued reset")
  let (dispatch, action) := advance dispatch now event
  let completed ← match action with
    | .admit => pure batch.completed
    | .publish (.result _) => pure (batch.completed.push dispatch)
    | _ => throw (Status.internal "invalid gRPC output reservation")
  let (state, frames, remainder) ← reserveCommand state command credit
  let pendingResponses := rotateResponseQueue state.pendingResponses (replaceQueueHead queue remainder)
  let state := replaceActive { state with pendingResponses } dispatch
  flushResponses { batch with state, frames := batch.frames ++ frames, completed } now

private structure Submission where
  call : Call
  commands : Array OutboundCommand
  outcome : CallLifecycle.Outcome

private structure Reservation where
  frames : Frames := #[]
  wakes : Array (IO Unit) := #[]
  waitForCredit : Option (Task (Option Unit)) := none

private def reserveResponses (mutex : Std.Mutex State) (emit : Emit) (submission : Option Submission) :
    Std.AtomicT State IO (Except Status Reservation) := do
  let mut state ← get
  if state.closing || (submission.isNone && state.pendingResponses.isEmpty) then return .ok {}
  let now ← MonoInstantNs.now
  if let some sub := submission then
    let some dispatch := active? state sub.call.ticket | return .ok {}
    let some stream := _root_.Http2.Connection.stream? state.protocol dispatch.streamId
      | return .ok {}
    unless stream.phase.localOpen && !dispatch.lifecycle.phase.sealed do return .ok {}
    let bytes := sub.commands.foldl (fun n cmd => n + cmd.bufferedBytes) 0
    if !dispatch.lifecycle.expiredAt now && pendingResponseBytes state + bytes >
        state.maxPendingResponseBytes then
      return .error (Status.resourceExhausted
        "HTTP/2 outbound buffer limit exceeded: peer is not consuming flow-controlled data")
    state := { state with
      pendingResponses := enqueueResponses state.pendingResponses sub.commands sub.outcome }
  if state.pendingResponses.isEmpty then return .ok {}
  let batch ← match flushResponses { state } now with
    | .ok batch => pure batch
    | .error status => return .error status
  let mut frames := batch.frames
  let mut wakes : Array (IO Unit) := #[]
  for dispatch in batch.completed do
    wakes := wakes.push (do
      dispatch.call.releaseTimer
      if let some ready := dispatch.outputReady then ready.resolve ())
  set batch.state
  for ticket in batch.expired do
    if submission.any (·.call.ticket == ticket) then
      let current ← get
      if let some dispatch := active? current ticket then
        let (expiring, _) := advance dispatch now .check
        match reserveDeadline current expiring now with
        | .ok (updated, settled, terminal) =>
            set (replaceActive updated settled)
            frames := frames ++ terminal
            wakes := wakes.push (do
              dispatch.call.releaseTimer
              discard <| dispatch.call.owner.cancelWith .deadline)
        | .error _ =>
            wakes := wakes.push (← fenceLocked mutex emit ticket .cancelled)
    else
      wakes := wakes.push (← fenceLocked mutex emit ticket .deadline)
  let mut waitForCredit := none
  if let some sub := submission then
    if sub.commands.any (fun cmd => match cmd with | .headers _ _ true => true | _ => false) then
      let current ← get
      if let some dispatch := active? current sub.call.ticket then
        unless dispatch.lifecycle.phase.sealed do
          let ready ← IO.Promise.new
          set (replaceActive current { dispatch with outputReady := some ready })
          waitForCredit := some ready.result?
  return .ok { frames, wakes, waitForCredit }

private def flushProtocolResponsesShared (mutex : Std.Mutex State) (emit : Emit)
    (submission : Option Submission := none) : Async (Except Status Unit) := do
  let result ← commitWithFrames mutex emit Reservation.frames
    (reserveResponses mutex emit submission) (fun r => do for wake in r.wakes do wake)
  match result with
  | .error status | .ok (_, .error status) => return .error status
  | .ok (reservation, .ok ()) =>
      if let some waiter := reservation.waitForCredit then discard <| Async.ofTask waiter
      return .ok ()

private def submit (mutex : Std.Mutex State) (emit : Emit) (call : Call)
    (commands : Array OutboundCommand) (status : Status := Status.ok) : GrpcM Unit :=
  GrpcM.ofAsyncExcept <| flushProtocolResponsesShared mutex emit (some {
    call, commands, outcome := if status.isOk then .success else .failure })

private def sendStatus (mutex : Std.Mutex State) (emit : Emit)
    (call : Call) (status : Status) : GrpcM Unit :=
  submit mutex emit call #[.headers call.ticket.streamId (terminalHeaders status {} {}) true] status

/-- The first receive of a non-OK stream distinguishes an empty trailers-only
response from a stream that produced messages before failing. -/
private def sendStream (mutex : Std.Mutex State) (emit : Emit) (call : Call)
    (context : RequestContext) (response : ServerStreamingResponse) (gzip : Bool) : GrpcM Unit := do
  let stream := response.messages
  let id := call.ticket.streamId
  let some responseCancel := call.responseCancel
    | stream.cancel
      throw (Status.internal "missing response stream owner")
  responseCancel.set (some (discard <| stream.cancel.runCatching))
  if ← call.owner.isCancelled then return
  let mut opened := false
  let mut drained := false
  let mut finalStatus := response.status
  let headers := OutboundCommand.headers id (responseHeaders gzip response.metadata) false
  if response.status.isOk then
    submit mutex emit call #[headers]
    opened := true
  repeat
    if ← call.owner.isCancelled then return
    let next ← GrpcM.ofAsync <| (Registry.clockBracket context.deadline stream.recv?).runCatching
    match next with
    | .error status =>
        finalStatus := status
        break
    | .ok none =>
        drained := true
        break
    | .ok (some message) =>
        unless opened do
          submit mutex emit call #[headers]
          opened := true
        match Message.encode (if gzip then Message.gzipped message else { data := message }) with
        | .error status =>
            finalStatus := status
            break
        | .ok bytes => submit mutex emit call #[.data id bytes false]
  let terminal := if opened then Headers.trailers finalStatus response.trailers
    else terminalHeaders finalStatus response.metadata response.trailers
  submit mutex emit call #[.headers id terminal true] finalStatus
  -- EOF alone cannot relinquish the callback. Queued DATA may still be
  -- discarded by a reset or deadline while the trailers wait for credit.
  if drained then
    let completed ← GrpcM.ofIO <| mutex.atomically do
      let some dispatch := active? (← get) call.ticket | return false
      return dispatch.lifecycle.phase.sealed && dispatch.lifecycle.phase.reason?.isNone
    if completed then responseCancel.set none

/-- Return the consumed message's deferred credit to the stream window
and reserve its WINDOW_UPDATE in the same connection transition. -/
private def grantProtocolRequestStreamCredit (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame -> IO Unit) (streamId : Nat) : Async (Except Status Unit) := do
  commitFramesAsync stateMutex emit do
    let state ← get
    match findActiveRequestStream? state.activeRequestStreams streamId with
    | none => pure (Except.ok #[])
    | some active =>
        match active.pendingRequestCredits[0]? with
        | none => pure (Except.ok #[])
        | some credit =>
            let decodedCredit := active.pendingRequestDecodedBytes[0]?.getD 0
            match ofHttp2 <| _root_.Http2.Connection.acknowledgeData
                state.protocol streamId credit with
            | .error status => pure (Except.error status)
            | .ok (protocol, frames) =>
                let active := {
                  active with
                  pendingRequestCredits :=
                    active.pendingRequestCredits.extract 1 active.pendingRequestCredits.size,
                  pendingRequestDecodedBytes := active.pendingRequestDecodedBytes.extract 1
                    active.pendingRequestDecodedBytes.size,
                  retainedDecodedBytes := active.retainedDecodedBytes - decodedCredit
                }
                set {
                  state with
                  protocol := protocol,
                  activeRequestStreams := replaceActiveRequestStream
                    state.activeRequestStreams active
                }
                pure (Except.ok frames)

/-- Wrap a streaming request body so each consumed message grants its deferred
stream flow-control credit back to the peer. -/
private def protocolCreditingRequestStream (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame -> IO Unit) (streamId : Nat)
    (inner : MessageStream ByteArray) : MessageStream ByteArray :=
  {
    recv? := ExceptT.mk do
      match ← inner.recv?.run with
      | .error status => pure (.error status)
      | .ok none => pure (.ok none)
      | .ok (some item) =>
          match ← grantProtocolRequestStreamCredit stateMutex emit streamId with
          | .ok () => pure (.ok (some item))
          | .error status => pure (.error status)
    cancel := inner.cancel
  }

/-- Drop the pending queue and reserve any stream-local failure before
releasing ownership. A rejection after partial DATA can only reset. -/
private def abortCall (mutex : Std.Mutex State) (emit : Emit) (ticket : CallLifecycle.Ticket)
    (rejection : Option Status := none) : Async (Except Status Unit) := do
  let commit : Std.AtomicT State IO (Except Status (Frames × IO Unit)) := do
    let state ← get
    let some dispatch := active? state ticket | return .ok (#[], pure ())
    if dispatch.lifecycle.phase.sealed then return .ok (#[], pure ())
    if !state.closing && dispatch.lifecycle.expiredAt (← MonoInstantNs.now) then
      return .ok (#[], ← fenceLocked mutex emit ticket .deadline)
    let id := ticket.streamId
    let mut commands := #[]
    if !state.closing && !protocolStreamClosed state id then
      if let some status := rejection then
        let partialMessage := dispatch.lifecycle.phase == .active .inMessage
        unless partialMessage do
          let fields := if dispatch.lifecycle.phase == .active .unopened then
              terminalHeaders status {} {} else Headers.trailers status
          commands := commands.push (OutboundCommand.headers id fields true)
      commands := commands.push (.reset id (if rejection.isSome then .enhanceYourCalm else .internalError))
    let wake ← fenceLocked mutex emit ticket .cancelled
    match reserveControl (← get) commands with
    | .ok (next, frames) =>
        set next
        return .ok (frames, wake)
    | .error _ => return .ok (#[], wake)
  match ← commitWithFrames mutex emit Prod.fst commit Prod.snd with
  | .error status => return .error status
  | .ok (_, sent) => return sent

private structure SharedFrameResult where
  requestFeeds : Array RequestStreamFeed := #[]
  body : Option (IO.Promise (Option ByteArray) × ByteArray) := none
  rejection : Option (CallLifecycle.Ticket × Status) := none

private def protocolDispatchForStream (state : State) (streamId : Nat) :
    Except Status (State × SharedFrameResult) := do
  let some stream := findStream? state.streams streamId | return (state, {})
  if stream.authorization.isNone || !stream.peerEnded then return (state, {})
  let some ticket := stream.authorizationTicket
    | throw (Status.internal "authorized request lost its ticket")
  let some dispatch := active? state ⟨streamId, ticket⟩ | return (state, {})
  let some body := dispatch.call.body
    | throw (Status.internal "authorized request lost its body gate")
  return ({ state with streams := removeStream state.streams streamId },
    { body := some (body, stream.body) })

private def rejectRequest (state : State) (streamId : Nat) (status : Status) :
    Except Status (State × SharedFrameResult) := do
  let some dispatch := state.activeDispatches.find? (·.streamId == streamId)
    | return (state, {})
  return (state, { rejection := some (dispatch.call.ticket, status) })

private def aggregateRequestWireLimit (registry : Registry) : Nat :=
  retainedDecodedRequestLimit registry

private def retainedDecodedMessageBytes (registry : Registry) (usesGzip : Bool)
    (messages : Array Message) : Except Status Nat :=
  messages.foldlM (init := 0) fun total message => do
    let message ← Message.decompress usesGzip
      (registry.maxReceiveMessageSize.getD Message.defaultMaxDecompressedSize) message
    pure (total + Message.prefixLength + message.data.size)

private def completeProtocolRequest (state : State) (streamId : Nat) :
    Except Status (State × SharedFrameResult) := do
  match findActiveRequestStream? state.activeRequestStreams streamId with
  | some active =>
      let state := {
        state with
        activeRequestStreams := removeActiveRequestStream state.activeRequestStreams streamId
      }
      let error := if active.decodeState.buffered.isEmpty then none
        else some (Status.internal "incomplete gRPC message")
      pure (state, { requestFeeds := #[{ producer := active.producer, error, close := true }] })
  | none =>
      match findStream? state.streams streamId with
      | none => pure (state, {})
      | some stream =>
          let stream := { stream with peerEnded := true }
          let state := { state with streams := replaceStream state.streams stream }
          protocolDispatchForStream state streamId

private def processProtocolDataEvent (registry : Registry) (state : State)
    (streamId : Nat) (bytes : ByteArray) (endStream : Bool) :
    Except Status (State × SharedFrameResult) := do
  match findActiveRequestStream? state.activeRequestStreams streamId with
  | some active =>
      match decodeActiveRequestBytes registry active bytes endStream with
      | .error status =>
          if status.code == .resourceExhausted then
            rejectRequest state streamId status
          else
            let state := {
              state with
              activeRequestStreams := removeActiveRequestStream state.activeRequestStreams streamId
            }
            pure (state, {
              requestFeeds := #[{ producer := active.producer, error := some status }]
            })
      | .ok (active, messages, close) =>
          let state := {
            state with
            activeRequestStreams := if close then
                removeActiveRequestStream state.activeRequestStreams streamId
              else
                replaceActiveRequestStream state.activeRequestStreams active
          }
          pure (state, { requestFeeds := #[{
            producer := active.producer,
            messages := messages,
            close := close
          }] })
  | none =>
      match findStream? state.streams streamId with
      | none => pure (state, {})
      | some stream =>
          -- Before authorization only retain raw bytes, bounded by one
          -- configured receive window. Do not decode or grant stream credit.
          if stream.authorization.isNone then
            let limit := aggregateRequestWireLimit registry + 65536
            if stream.body.size + bytes.size > limit then
              return ← rejectRequest state streamId
                (Status.resourceExhausted "gRPC pending authorization buffer limit exceeded")
            let stream := { stream with
              body := stream.body.append bytes, peerEnded := stream.peerEnded || endStream }
            return ({ state with streams := replaceStream state.streams stream }, {})
          let limit := aggregateRequestWireLimit registry
          if stream.body.size + bytes.size > limit then
            rejectRequest state streamId <| Status.resourceExhausted
              s!"gRPC aggregate request exceeds configured wire buffer limit {limit}"
          else
            match Message.decodeChunkWithLimit registry.maxReceiveMessageSize
                stream.decodeState bytes with
            | .error status => rejectRequest state streamId status
            | .ok decoded =>
                let preflight ← match stream.requestPreflight with
                  | some preflight => pure preflight
                  | none => throw (Status.internal
                      "request DATA arrived before gRPC header preflight completed")
                match retainedDecodedMessageBytes registry preflight.requestUsesGzip
                    decoded.messages with
                | .error status => rejectRequest state streamId status
                | .ok addedDecodedBytes =>
                    let retainedDecodedBytes :=
                      stream.retainedDecodedBytes + addedDecodedBytes
                    let decodedLimit := retainedDecodedRequestLimit registry
                    if retainedDecodedBytes > decodedLimit then
                      rejectRequest state streamId <| Status.resourceExhausted
                        s!"gRPC aggregate request exceeds retained decoded-byte limit {decodedLimit}"
                    else
                      let stream := {
                        stream with
                        body := stream.body.append bytes,
                        decodeState := { buffered := decoded.buffered },
                        retainedDecodedBytes := retainedDecodedBytes,
                        peerEnded := stream.peerEnded || endStream
                      }
                      let state := { state with streams := replaceStream state.streams stream }
                      if endStream then
                        protocolDispatchForStream state streamId
                      else
                        pure (state, {})

private def deliver (mutex : Std.Mutex State) (emit : Emit) (result : SharedFrameResult) :
    Async (Except Status Unit) := do
  if let some (ticket, status) := result.rejection then
    return ← abortCall mutex emit ticket (some status)
  if let some (gate, bytes) := result.body then gate.resolve (some bytes)
  for feed in result.requestFeeds do
    for message in feed.messages do
      if let .error _ ← (feed.producer.send message).runCatching then
        -- A reset, deadline or early response can withdraw this input after
        -- the DATA event was committed. Such a failure is stream-local.
        break
    if let some status := feed.error then
      discard <| (feed.producer.fail status).runCatching
    else if feed.close then
      discard <| feed.producer.close.runCatching
  return .ok ()

private def processInput (mutex : Std.Mutex State) (emit : Emit) (id : Nat)
    (process : State → Except Status (State × SharedFrameResult)) : Async (Except Status Unit) := do
  let result ← mutex.atomically (m := IO) do
    let state ← get
    if state.closing || protocolStreamClosed state id then return Except.ok {}
    match process state with
    | .error status => return Except.error status
    | .ok (next, result) => set next; return Except.ok result
  match result with
  | .error status => return .error status
  | .ok result => deliver mutex emit result

private structure Ready where
  committed : Authorization.Committed
  publication : Authorization.Publication committed
  messages : Option (MessageStream ByteArray)

private def selectHandler {registry : Registry} {entry : MethodEntry} {request : RequestContext}
    (result : Except Status (Registry.Authorization.Decision registry entry request)) :
    Except Status (Registry.Authorization.Acceptance registry entry request) :=
  match result with
  | .error status | .ok ⟨.reject status, _⟩ => .error status
  | .ok ⟨.accept handler, accepted⟩ => .ok ⟨handler, accepted⟩

private def incremental : RpcShape → Bool
  | .clientStreaming | .bidirectionalStreaming => true
  | .unary | .serverStreaming => false

/-- Install the incremental input or the body gate at authorization commit.
The exact task is already published. The pre-authorization prefix goes
through the same framing, decompression and retained-byte checks as live
DATA. Preserve FIFO by admitting that prefix before publishing a producer. -/
private def commitAuthorization (mutex : Std.Mutex State) (emit : Emit) (call : Call)
    (ctx : Authorization.Context) (preflight : Headers.RequestPreflight)
    (accepted : Registry.Authorization.Acceptance ctx.registry ctx.entry ctx.request) :
    GrpcM Ready := do
  ctx.request.checkActive
  let id := ctx.streamId
  let producer? ← if incremental ctx.entry.shape then
      some <$> ctx.request.pipe (α := ByteArray) none
    else pure none
  let messages := producer?.map fun producer =>
    let input := protocolCreditingRequestStream mutex emit id producer.stream
    { input with cancel := GrpcM.ofAsync (cancelOnce call.requestCancel) }
  if let some producer := producer? then
    let some requestCancel := call.requestCancel
      | throw (Status.internal "missing request stream owner")
    requestCancel.set (some (do
      mutex.atomically (m := IO) do
        modify fun state => { state with
          activeRequestStreams := removeActiveRequestStream state.activeRequestStreams id }
      discard <| producer.cancel.runCatching))
  let stopped := Status.cancelled "request authorization cancelled"
  let result ← GrpcM.ofIO <| mutex.atomically do
    let state ← get
    let some stream := findStream? state.streams id | return Except.error stopped
    let owned := (active? state call.ticket).isSome
    let observation : Authorization.CommitObservation := {
      closing := state.closing, owned, cancelled := ← call.owner.isCancelled
      streamTicket := stream.authorizationTicket, metadata := stream.requestMetadata }
    let some committed := Authorization.commit? ctx accepted observation | return Except.error stopped
    let some publication := Authorization.publication? committed state.closing owned
      | return Except.error stopped
    if let some deadline := ctx.request.deadline then
      if deadline.expiredAt (← MonoInstantNs.now) then return Except.error Deadline.exceededStatus
    let ready : Ready := { committed, publication, messages }
    let mut updated := state
    let mut pending : SharedFrameResult := {}
    let mut wakes : Array (BaseIO Unit) := #[]
    if let some producer := producer? then
      let active : ActiveRequestStream := { streamId := id, producer, usesGzip := preflight.requestUsesGzip }
      updated := { updated with
        streams := removeStream updated.streams id
        activeRequestStreams := updated.activeRequestStreams.push active }
    else if call.body.isSome then
      updated := { updated with
        streams := replaceStream updated.streams { stream with body := .empty, peerEnded := false, authorization := some committed } }
    else
      updated := { updated with streams := removeStream updated.streams id }
    if !stream.body.isEmpty || stream.peerEnded then
      match processProtocolDataEvent ctx.registry updated id stream.body stream.peerEnded with
      | .error status => return Except.error status
      | .ok (next, result) =>
          updated := next
          pending := result
          -- This producer is fresh, unbounded by item count and private
          -- until commit. Its byte budget is the HTTP/2 receive window.
          for feed in result.requestFeeds do
            for item in feed.messages do
              let (admitted, wake) ← feed.producer.trySendDeferred item
              wakes := wakes.push wake
              unless admitted matches .ok true do
                pending := { pending with
                  rejection := some (call.ticket, Status.internal "unable to stage authorized DATA") }
                break
          pending := { pending with requestFeeds := result.requestFeeds.map fun f => { f with messages := #[] } }
    set updated
    return Except.ok (ready, pending, wakes)
  let (ready, pending, wakes) ← GrpcM.ofExcept result
  for wake in wakes do wake
  GrpcM.ofAsyncExcept (deliver mutex emit pending)
  ctx.request.checkActive
  return ready

private inductive Launch where
  | inlineResult (result : Except Status Ready) (body : Option ByteArray)
  | effectful
  deriving Nonempty

private def authorizeEffectful (mutex : Std.Mutex State) (emit : Emit) (call : Call)
    (ctx : Authorization.Context) (preflight : Headers.RequestPreflight) : GrpcM Ready := do
  ctx.request.checkActive
  let decision ← Registry.clockBracket ctx.request.deadline
    (ctx.registry.authorizeRequestHeadersCertified ctx.entry ctx.request)
  let accepted ← GrpcM.ofExcept (selectHandler (.ok decision))
  commitAuthorization mutex emit call ctx preflight accepted

private def runInvocation (mutex : Std.Mutex State) (emit : Emit) (call : Call)
    (invocation : Authorization.Invocation) : GrpcM Unit := do
  let ctx := invocation.committed.context
  let gzip := ctx.registry.enableResponseCompression && invocation.preflight.clientAcceptsGzip
  match ← GrpcM.ofAsync invocation.run.runCatching with
  | .error status => sendStatus mutex emit call status
  | .ok (.unary response) =>
      let commands ← GrpcM.ofExcept (unaryResponseCommands ctx.streamId response gzip)
      submit mutex emit call commands response.status
  | .ok (.streaming response) =>
      sendStream mutex emit call ctx.request response gzip

private def executeCall (mutex : Std.Mutex State) (emit : Emit) (call : Call)
    (ctx : Authorization.Context) (preflight : Headers.RequestPreflight) (launch : Launch) :
    GrpcM Unit := do
  let prepared ← match launch with
    | .inlineResult result _ => pure result
    | .effectful => GrpcM.ofAsync (authorizeEffectful mutex emit call ctx preflight).runCatching
  let ready ← match prepared with
    | .error status => return ← sendStatus mutex emit call status
    | .ok ready => pure ready
  let input ← match ready.messages, call.body with
    | some messages, _ => pure (Registry.Input.stream messages)
    | none, none => pure (.body .empty)
    | none, some gate =>
        let received ← match launch with
          | .inlineResult _ body => pure body
          | .effectful => GrpcM.awaitPromise gate
        let some bytes := received | return
        pure (.body bytes)
  -- Keep entry in the call's GrpcM. runCall already handles an aborted
  -- publication or invocation, including an IO error after suspension.
  Authorization.runGated ready.committed ready.publication fun admission =>
    runInvocation mutex emit call { committed := ready.committed, admission, preflight, input }

/-- The sole logical call task. Admission and cleanup belong to the
same task unless an external fence has already taken ownership. -/
private def runCall (mutex : Std.Mutex State) (emit : Emit) (call : Call)
    (ctx : Authorization.Context) (preflight : Headers.RequestPreflight)
    (launch? : Option Launch) : Async Unit := do
  try
    match launch? with
    | none => discard <| abortCall mutex emit call.ticket
    | some launch =>
        if let .error _ ← (executeCall mutex emit call ctx preflight launch).runCatching then
          discard <| abortCall mutex emit call.ticket
  finally
    call.releaseTimer
    if call.requestCancel.isSome || call.responseCancel.isSome then
      -- An external winner owns both callbacks, including late registrations.
      -- A self-settled ticket can no longer be fenced during local cleanup.
      let owns ← mutex.atomically (m := IO) do
        return (active? (← get) call.ticket).any (·.lifecycle.phase.sealed)
      if owns then call.cancelStreams
    withDrainCheck (m := IO) mutex do
      let state ← get
      if let some dispatch := active? state call.ticket then
        let (_, action) := advance dispatch (← MonoInstantNs.now) .returned
        if action == .release then
          set (clearStream (removeActive state call.ticket) ctx.streamId)

private def rejectHeaders (mutex : Std.Mutex State) (emit : Emit) (id : Nat)
    (status : Status) : Async (Except Status Unit) :=
  sendControl mutex emit #[.headers id (terminalHeaders status {} {}) true]

private inductive StartAdmission where
  | closed
  | refused
  | reserved

/-- Reserve before invoking even a pure policy. The only work between
reservation and its consumption is pure code or BaseIO. Publication
consumes the reservation in the same transition that installs the task. -/
private def reserveStart (mutex : Std.Mutex State) (id : Nat) : BaseIO StartAdmission :=
  mutex.atomically do
    let state ← get
    if state.closing || protocolStreamClosed state id then return .closed
    if state.callOwnerCount ≥ state.maxCallOwners then return .refused
    set { state with startingCalls := state.startingCalls + 1 }
    return .reserved

private inductive StartResult where
  | closed
  | expired
  | rejected (status : Status)
  | published (call : Call) (scheduler : Option DeadlineScheduler)
      (generation : Nat) (gate : IO.Promise Launch)

/-- Publish first, then release the task. Pure authorization commits inline
at END_HEADERS, without an authorization task or a staged DATA round trip.
Effectful authorization uses the call task itself and never parks the reader. -/
private def startCall (mutex : Std.Mutex State) (emit : Emit)
    (registry : Registry) (id : Nat) (entry : MethodEntry)
    (preflight : Headers.RequestPreflight) (metadata : _root_.Http2.Headers)
    (endStream : Bool) (receivedAt : MonoInstantNs) : Async (Except Status Unit) := do
  let deadline ← Deadline.fromTimeoutAt? preflight.timeout (some receivedAt)
  let owner ← Cancellation.create
  let request : RequestContext := {
    method := preflight.method, metadata, timeout := preflight.timeout, deadline
    cancellation := owner.signal }
  let rejectExpired : Async (Except Status Unit) := do
    discard <| owner.cancelWith .deadline
    rejectHeaders mutex emit id Deadline.exceededStatus
  if let some limit := deadline then
    if limit.expiredAt (← MonoInstantNs.now) then return ← rejectExpired
  match ← reserveStart mutex id with
  | .closed => return .ok ()
  | .refused => return ← sendControl mutex emit #[.reset id .refusedStream]
  | .reserved => pure ()
  let decision := (registry.authorizePure? entry request).map selectHandler
  let publish : BaseIO StartResult := withDrainCheck mutex do
    modify fun state => { state with startingCalls := state.startingCalls - 1 }
    let state ← get
    if state.closing || protocolStreamClosed state id then return .closed
    let ticket : CallLifecycle.Ticket := ⟨id, state.nextAuthorizationTicket⟩
    let step := CallLifecycle.step (CallLifecycle.initial ticket deadline)
      { ticket, now := ← MonoInstantNs.now, command := .activate }
    unless step.action == .admit do return .expired
    if let some (.error status) := decision then return .rejected status
    let scheduler ← if deadline.isSome && state.deadlineScheduler.isNone then
        some <$> DeadlineScheduler.new else pure state.deadlineScheduler
    let streaming := entry.shape == .serverStreaming || entry.shape == .bidirectionalStreaming
    let call : Call := {
      ticket, owner, release := ← (if deadline.isSome then some <$> IO.mkRef none else pure none)
      requestCancel := ← (if incremental entry.shape then some <$> IO.mkRef none else pure none)
      responseCancel := ← (if streaming then some <$> IO.mkRef none else pure none)
      body := ← (if endStream || incremental entry.shape then pure none else some <$> IO.Promise.new) }
    let stream : StreamState := {
      streamId := id, authorizationTicket := some ticket.generation, peerEnded := endStream
      requestMetadata := some metadata, requestPreflight := some preflight
      endHeadersReceivedAt := some receivedAt, deadline }
    let ctx : Authorization.Context := ⟨id, ticket.generation, registry, entry, request⟩
    let (gate, task) ← gatedTask (runCall mutex emit call ctx preflight)
    let dispatch : ActiveDispatch := { call, lifecycle := step.state, task }
    set { state with
      deadlineScheduler := scheduler, streams := replaceStream state.streams stream
      activeDispatches := state.activeDispatches.push dispatch
      nextAuthorizationTicket := ticket.generation + 1
      callTasksStarted := state.callTasksStarted + 1 }
    return .published call scheduler ctx.ticket gate
  let (call, scheduler, generation, gate) ← match ← publish with
    | .closed => return .ok ()
    | .expired => return ← rejectExpired
    | .rejected status => return ← rejectHeaders mutex emit id status
    | .published call scheduler generation gate => pure (call, scheduler, generation, gate)
  try
    if let (some deadline, some scheduler, some ref) := (deadline, scheduler, call.release) then
      let release ← scheduler.register deadline
        (fence mutex emit call.ticket .deadline) (fence mutex emit call.ticket .disconnected)
      ref.set (some release)
      -- Shutdown or a very short deadline can race registration.
      if ← owner.isCancelled then call.releaseTimer
    match decision with
    | some (.ok accepted) =>
        let ctx : Authorization.Context := ⟨id, generation, registry, entry, request⟩
        let result ← (commitAuthorization mutex emit call ctx preflight accepted).runCatching
        -- A non-streaming input cannot run until END_STREAM. Keep the exact
        -- call task published but suspended on its launch gate until DATA
        -- or a fence supplies the body. The synchronous callback only releases
        -- that gate. No handler or cleanup runs on the connection reader.
        if let (some body, .ok _) := (call.body, result) then
          BaseIO.chainTask body.result? (sync := true) fun value =>
            gate.resolve (.inlineResult result value.join)
        else
          gate.resolve (.inlineResult result none)
    | some (.error status) => gate.resolve (.inlineResult (.error status) none)
    | none => gate.resolve .effectful
    return .ok ()
  catch error =>
    gate.resolve (.inlineResult (.error (Status.ofIOError error)) none)
    return .error (Status.ofIOError error)

private def processProtocolEventShared (registry : Registry) (stateMutex : Std.Mutex State)
    (emit : Emit) (receivedAt : MonoInstantNs) :
    _root_.Http2.Connection.Event → Async (Except Status Unit)
  | .headers streamId metadata endStream trailers => do
      if trailers then
        return ← processInput stateMutex emit streamId (fun s => completeProtocolRequest s streamId)
      if ← stateMutex.atomically (m := IO) do
          let s ← get
          return s.closing || protocolStreamClosed s streamId
        then return .ok ()
      match Transport.preflightRequest registry metadata with
      | .rejectHttp code => sendControl stateMutex emit (httpStatusCommands streamId code)
      | .rejectGrpc status => rejectHeaders stateMutex emit streamId status
      | .accept entry preflight =>
          startCall stateMutex emit registry streamId entry preflight metadata endStream receivedAt
  | .data streamId bytes endStream =>
      processInput stateMutex emit streamId fun state =>
        processProtocolDataEvent registry state streamId bytes endStream
  -- The reset has already fenced its ticket in the protocol transition.
  | .reset .. | .streamError .. => pure (.ok ())
  | .pingAcknowledged payload => do
      stateMutex.atomically do
        modify fun state =>
          if state.pendingKeepalivePing == some payload then
            { state with pendingKeepalivePing := none }
          else
            state
      pure (.ok ())
  -- SETTINGS, including the HPACK limit, was applied when its ACK was queued.
  | .settingsChanged _ | .settingsAcknowledged | .goAway _ _ _ | .priority _ =>
      pure (.ok ())


/-- Publish peer settings and reset fences atomically with the protocol
transition. A later reset in the same chunk already supersedes earlier DATA.
Only detached signals run after unlock, before waiting on writer admission. -/
private structure Processed where
  frames : Frames := #[]
  events : Array _root_.Http2.Connection.Event := #[]
  terminalError? : Option _root_.Http2.Error := none
  wakes : Array (IO Unit) := #[]

def processBytesSharedWithOwned (registry : Registry) (stateMutex : Std.Mutex State)
    (chunk : ByteArray)
    (emit : Array _root_.Http2.Frame -> IO Unit) : Std.Async.Async (Except ProcessError Unit) := do
  let receivedAt ← MonoInstantNs.now
  let commit : Std.AtomicT State IO (Except ProcessError Processed) := do
    let state ← get
    if state.closing then
      pure (Except.ok {})
    else
      match _root_.Http2.Connection.processBytes state.protocol chunk with
      | .error error => pure (Except.error (ProcessError.http2 error))
      | .ok result =>
          -- Publish peer SETTINGS and the zero-table concurrency policy in
          -- the same critical section. A response task must never observe the
          -- foundation's intermediate nonzero encoder state between parsing
          -- SETTINGS and delivering its semantic event.
          let protocol := {
            result.state with
            hpackEncode := _root_.Http2.Hpack.setMaxAllowedSizeWithoutDynamicTable
              result.state.hpackEncode result.state.peerSettings.headerTableSize
          }
          set { state with protocol := protocol }
          let mut wakes := #[]
          for event in result.events do
            match event with
            | .reset id _ | .streamError id _ _ =>
                let current ← get
                if let some dispatch := current.activeDispatches.find? (·.streamId == id) then
                  wakes := wakes.push (← fenceLocked stateMutex emit dispatch.call.ticket .peerReset)
                else if let some retiring := current.retiringCalls.find? (·.dispatch.streamId == id) then
                  discard <| fenceLocked stateMutex emit retiring.dispatch.call.ticket .peerReset
                modify fun s => clearStream s id
            | _ => pure ()
          return .ok ⟨result.outbound, result.events, result.error?, wakes⟩
  let processed ← commitWithFrames stateMutex emit Processed.frames commit
    (fun result => do for wake in result.wakes do wake)
  match processed with
  | .error error => pure (.error error)
  | .ok (⟨_, events, terminalError?, _⟩, outcome) =>
      let mut applicationError? := match outcome with
        | .error status => some status
        | .ok () => none
      -- A later frame in this chunk may already have selected a connection
      -- error. Process preceding valid semantic events only until their first
      -- application failure, then preserve the terminal RFC error below.
      if applicationError?.isNone then
        for event in events do
          if applicationError?.isNone then
            match ← processProtocolEventShared registry stateMutex emit receivedAt event with
            | .error status => applicationError? := some status
            | .ok () => pure ()
      if applicationError?.isNone then
        match ← flushProtocolResponsesShared stateMutex emit with
        | .error status => applicationError? := some status
        | .ok () => pure ()
      match terminalError?, applicationError? with
      | some error, _ => pure (.error (.http2 error))
      | none, some status => pure (.error (.application status))
      | none, none => pure (.ok ())

/-- Encode a complete batch at its reserved writer position. -/
def emitEncoded (emit : ByteArray → IO Unit) (frames : Array _root_.Http2.Frame) : IO Unit := do
  match ofHttp2 <| _root_.Http2.Frame.encodeBatch frames with
  | .ok bytes => unless bytes.isEmpty do emit bytes
  | .error status => throw (IO.userError status.messageD)

def processBytesEncodedSharedWithOwned (registry : Registry) (stateMutex : Std.Mutex State)
    (chunk : ByteArray) (emit : ByteArray -> IO Unit) :
    Std.Async.Async (Except ProcessError Unit) :=
  processBytesSharedWithOwned registry stateMutex chunk (emitEncoded emit)

theorem defaultStreamWindow_admits_max_message :
    Message.prefixLength + Message.defaultMaxDecompressedSize ≤ defaultStreamWindow := by
  decide

end Connection
end Http2
end Grpc
