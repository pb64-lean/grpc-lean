module

public import Std.Sync.Mutex
public import Http2.Connection
public import Grpc.Http2.Grpc
import Std.Async.Timer
import Std.Data.HashMap
import Std.Sync.Channel

-- Preserve dependent command return types under the pinned compiler.
set_option backward.do.legacy true

public section

namespace Grpc
namespace Http2
namespace Connection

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
  /-- The timer target currently owned by the scheduler.  It may be earlier
  than every live registration after a fast call unregisters; that is harmless
  and avoids rearming the shared timer on every RPC. -/
  scheduled : Option MonoInstantNs := none
  registrations : Std.HashMap Nat ScheduledDeadline := {}
  /-- Header-authorized calls that are still waiting for END_STREAM.  These
  are keyed by HTTP/2 stream id so frame transitions can update them in place
  instead of allocating one timer task (or accumulating stale registrations)
  per request. -/
  pendingBodies : Std.HashMap Nat ScheduledDeadline := {}
  failed : Bool := false
  deriving Inhabited

/-- One independent deadline owner per HTTP/2 connection.  Registrations are
cheap hash-map operations; a single native timer services all active calls.
The task is independent of frame processing and the connection-state mutex, so
deadline delivery does not depend on the socket loop returning from user IO. -/
structure DeadlineScheduler where
  private state : Std.Mutex DeadlineSchedulerState
  private wake : Std.Channel Unit
  private stopped : IO.Ref Bool
  private task : IO.Ref (Option (Task (Except IO.Error Unit)))

namespace DeadlineScheduler

private inductive Event where
  | wake
  | deadline

private def millisecondsUntil (deadline : MonoInstantNs) : IO Nat := do
  return (deadline.remainingAt (← MonoInstantNs.now)).timerChunkMs

private def nextEvent (scheduler : DeadlineScheduler) (deadline? : Option MonoInstantNs) :
    Std.Async.Async Event := do
  match deadline? with
  | none =>
      discard <| Std.Async.Async.ofTask (← scheduler.wake.recv)
      pure .wake
  | some deadline =>
      let remaining ← millisecondsUntil deadline
      if remaining == 0 then
        pure .deadline
      else
        let timer ← Std.Async.Selector.sleep
          (Std.Time.Millisecond.Offset.ofNat remaining)
        Std.Async.Selectable.one #[
          Std.Async.Selectable.case scheduler.wake.recvSelector fun _ => pure Event.wake,
          Std.Async.Selectable.case timer fun _ => pure Event.deadline
        ]

private def expireDue (scheduler : DeadlineScheduler) : IO Unit := do
  let now ← MonoInstantNs.now
  let expirations ← scheduler.state.atomically do
    let state ← get
    let due := state.registrations.valuesArray.filter fun item => item.deadline.expiredAt now
    let future := state.registrations.filter fun _ item => !item.deadline.expiredAt now
    let pendingDue := state.pendingBodies.valuesArray.filter fun item => item.deadline.expiredAt now
    let pendingFuture := state.pendingBodies.filter fun _ item => !item.deadline.expiredAt now
    let scheduled := future.fold (init := none) fun nearest _ item =>
      match nearest with
      | none => some item.deadline
      | some deadline => some (if deadline.nanos ≤ item.deadline.nanos then deadline else item.deadline)
    let scheduled := pendingFuture.fold (init := scheduled) fun nearest _ item =>
      match nearest with
      | none => some item.deadline
      | some deadline => some (if deadline.nanos ≤ item.deadline.nanos then deadline else item.deadline)
    set {
      state with
      scheduled := scheduled,
      registrations := future,
      pendingBodies := pendingFuture
    }
    pure ((due.append pendingDue).map (·.expire))
  for expiration in expirations do
    try
      expiration
    catch _ =>
      pure ()

private def failAll (scheduler : DeadlineScheduler) : IO Unit := do
  let failures ← scheduler.state.atomically do
    let state ← get
    set {
      state with
      scheduled := none,
      registrations := {},
      pendingBodies := {},
      failed := true
    }
    pure ((state.registrations.valuesArray.append state.pendingBodies.valuesArray).map (·.fail))
  scheduler.stopped.set true
  for fail in failures do
    try
      fail
    catch _ =>
      pure ()

private partial def loop (scheduler : DeadlineScheduler) : Std.Async.Async Unit := do
  if ← scheduler.stopped.get then
    pure ()
  else
    let scheduled ← scheduler.state.atomically do
      pure (← get).scheduled
    match ← nextEvent scheduler scheduled with
    | .wake => loop scheduler
    | .deadline =>
        expireDue scheduler
        loop scheduler

/-- Start an independent per-connection deadline scheduler. -/
def new : IO DeadlineScheduler := do
  let state ← Std.Mutex.new (default : DeadlineSchedulerState)
  let wake ← Std.Channel.new
  let stopped ← IO.mkRef false
  let taskRef ← IO.mkRef (none : Option (Task (Except IO.Error Unit)))
  let scheduler : DeadlineScheduler := {
    state := state,
    wake := wake,
    stopped := stopped,
    task := taskRef
  }
  let task ← Std.Async.Async.toIO do
    try
      loop scheduler
    catch _ =>
      -- A failed shared timer must never leave live calls waiting forever.
      -- Fail their normal cancellation race and make future registration
      -- fail closed; the connection owner still retains and joins each child.
      failAll scheduler
  taskRef.set (some task)
  pure scheduler

/-- Register a one-shot absolute deadline and return its idempotent release. -/
def register (scheduler : DeadlineScheduler) (deadline : MonoInstantNs)
    (expire fail : IO Unit) :
    IO (IO Unit) := do
  let (id?, shouldWake) ← scheduler.state.atomically do
    let state ← get
    if state.failed then
      pure (none, false)
    else
      let id := state.nextId
      let shouldWake := match state.scheduled with
        | none => true
        | some scheduled => deadline.nanos < scheduled.nanos
      set {
        state with
        nextId := id + 1,
        scheduled := if shouldWake then some deadline else state.scheduled,
        registrations := state.registrations.insert id {
          deadline := deadline,
          expire := expire,
          fail := fail
        }
      }
      pure (some id, shouldWake)
  match id? with
  | none =>
      fail
      pure (pure ())
  | some id =>
      if shouldWake then
        discard <| scheduler.wake.trySend ()
      pure do
        scheduler.state.atomically do
          modify fun state => {
            state with registrations := state.registrations.erase id
          }

/-- Counts live callbacks, including those holding incomplete request bodies. -/
def registrationCount (scheduler : DeadlineScheduler) : IO Nat :=
  scheduler.state.atomically do
    let state ← get
    pure (state.registrations.size + state.pendingBodies.size)

/-- Reconcile the one timer registration owned by an incomplete request body.
Unchanged DATA frames are a no-op; completion/reset erases by stream id, and a
newly authorized body installs exactly one callback on the connection timer.
Return the notification to run after releasing the connection mutex. -/
private def reconcilePendingBody (scheduler : DeadlineScheduler) (streamId : Nat)
    (deadline? : Option MonoInstantNs) (expire fail : MonoInstantNs → IO Unit) : IO (IO Unit) := do
  let (failedDeadline?, shouldWake) ← scheduler.state.atomically do
    let state ← get
    match deadline? with
    | none =>
        set { state with pendingBodies := state.pendingBodies.erase streamId }
        pure (none, false)
    | some deadline =>
        if state.failed then
          pure (some deadline, false)
        else
          match state.pendingBodies.get? streamId with
          | some existing =>
              if existing.deadline == deadline then
                pure (none, false)
              else
                let shouldWake := state.scheduled.all fun scheduled => deadline.nanos < scheduled.nanos
                set {
                  state with
                  scheduled := if shouldWake then some deadline else state.scheduled,
                  pendingBodies := state.pendingBodies.insert streamId {
                    deadline := deadline,
                    expire := expire deadline,
                    fail := fail deadline
                  }
                }
                pure (none, shouldWake)
          | none =>
              let shouldWake := state.scheduled.all fun scheduled => deadline.nanos < scheduled.nanos
              set {
                state with
                scheduled := if shouldWake then some deadline else state.scheduled,
                pendingBodies := state.pendingBodies.insert streamId {
                  deadline := deadline,
                  expire := expire deadline,
                  fail := fail deadline
                }
              }
              pure (none, shouldWake)
  pure do
    match failedDeadline? with
    | some deadline =>
        try fail deadline catch _ => pure ()
    | none =>
        if shouldWake then
          discard <| scheduler.wake.trySend ()

/-- Stop and join the exact scheduler task. -/
def shutdown (scheduler : DeadlineScheduler) : Std.Async.Async Unit := do
  -- Close registration before waking/joining.  Otherwise a call racing
  -- shutdown could register successfully after the scheduler task had exited
  -- and wait forever for a deadline that no task can deliver.
  failAll scheduler
  discard <| scheduler.wake.trySend ()
  match ← scheduler.task.modifyGet fun task? => (task?, none) with
  | none => pure ()
  | some task =>
      try
        discard <| Std.Async.Async.ofAsyncTask task
      catch _ =>
        pure ()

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

/-- The pending publication token was still owned when the exact handler task
was installed. Stream identifiers are not reused by the managed HTTP/2 driver. -/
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

private def runGated (committed : Committed)
    (registered : IO.Promise (Option (Publication committed))) (cancelled : IO.Ref Bool)
    (action : Admission committed → Std.Async.Async Unit) : Std.Async.Async Unit :=
  (dispatchProgram committed).interpretWith (fun command => do
    match command with
    | .awaitPublication =>
        Std.Async.Async.ofAsyncTask <| registered.result?.map (sync := true) fun
          | some published => .ok published
          | none => .error (IO.userError "dispatch registration gate was dropped")
    | .readCancelled => cancelled.get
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
  /-- Aggregate request body bytes retained for handlers that do not consume a
  live `MessageStream`. -/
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
  private owner : Option Cancellation := none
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

private structure DeadlineChild where
  cancel? : Option (IO Unit)
  expire? : Option (IO Unit)
  join : Std.Async.Async Unit

structure ActiveDispatch where
  streamId : Nat
  task : Task (Except IO.Error Unit)
  private owner : Cancellation
  cancelled : IO.Ref Bool
  requestStreamCancel : IO.Ref (Option (IO Unit))
  responseStreamCancel : IO.Ref (Option (IO Unit))
  /-- Exact handler/stream-receive child currently owned by a timed dispatch. -/
  private deadlineChild : Option (IO.Ref (Option DeadlineChild)) := none

/-- A custom request-header authorizer currently owned by the connection.
The callback itself runs without the connection-state mutex.  Keeping its
cancellation flag and exact child handle here lets shutdown signal it without
waiting for arbitrary user IO to release that mutex. -/
structure ActiveAuthorization where
  streamId : Nat
  private ticket : Nat := 0
  private owner : Cancellation
  cancelled : IO.Ref Bool
  private deadlineChild : IO.Ref (Option DeadlineChild)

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
  deriving Inhabited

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
  /-- Connection-wide retained DATA budget, normally one configured maximum
  response message plus its gRPC prefix. -/
  maxPendingResponseBytes : Nat := maxPendingOutboundBytes
  streams : Array StreamState := #[]
  activeRequestStreams : Array ActiveRequestStream := #[]
  activeDispatches : Array ActiveDispatch := #[]
  activeAuthorizations : Array ActiveAuthorization := #[]
  /-- Monotonic allocation counter within a managed connection. -/
  nextAuthorizationTicket : Nat := 0
  /-- Requests detached from inbound buffering whose gated handler task has not
  yet been published in `activeDispatches`.  This is an ownership token, not
  merely a diagnostic: graceful drain must count it, and a concurrent stream
  reset removes it so the later publication attempt cannot start a handler for
  a stream the peer already closed. -/
  pendingDispatchPublications : Array Nat := #[]
  pendingKeepalivePing : Option ByteArray := none
  /-- Independent owner for active handler deadlines.  Direct state-machine
  users may leave this absent and retain the per-call timer fallback. -/
  deadlineScheduler : Option DeadlineScheduler := none
  deriving Inhabited

def initialState (maxConcurrentStreams : Option Nat := none)
    (maxHeaderListSize : Option Nat := none)
    (initialWindowSize : Nat := defaultStreamWindow) : State :=
  let protocol := _root_.Http2.Connection.initial .server {
      maxConcurrentStreams := maxConcurrentStreams,
      initialWindowSize := initialWindowSize,
      maxHeaderListSize := maxHeaderListSize
    }
  {
    (default : State) with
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
        && state.activeDispatches.isEmpty
        && state.activeAuthorizations.isEmpty
        && state.pendingDispatchPublications.isEmpty
        && state.pendingResponses.isEmpty
        && state.pendingWrites == 0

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

private def activeDispatchesForStream (dispatches : Array ActiveDispatch) (streamId : Nat) :
    Array ActiveDispatch :=
  dispatches.filter (fun dispatch => dispatch.streamId == streamId)

private def removeActiveDispatchesForStream (dispatches : Array ActiveDispatch) (streamId : Nat) :
    Array ActiveDispatch :=
  dispatches.filter (fun dispatch => dispatch.streamId != streamId)

private def removeActiveAuthorizationsForStream
    (authorizations : Array ActiveAuthorization) (streamId : Nat) :
    Array ActiveAuthorization :=
  authorizations.filter (fun authorization => authorization.streamId != streamId)

private def activeAuthorizationsForStream
    (authorizations : Array ActiveAuthorization) (streamId : Nat) :
    Array ActiveAuthorization :=
  authorizations.filter (fun authorization => authorization.streamId == streamId)

def containsStreamId (streamIds : Array Nat) (streamId : Nat) : Bool :=
  streamIds.any (· == streamId)

private def removeStreamId (streamIds : Array Nat) (streamId : Nat) : Array Nat :=
  streamIds.filter (· != streamId)

private def pushUniqueStreamId (streamIds : Array Nat) (streamId : Nat) : Array Nat :=
  if containsStreamId streamIds streamId then
    streamIds
  else
    streamIds.push streamId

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
    (command : OutboundCommand) : Array PendingResponseQueue :=
  if queues.any (·.streamId == command.streamId) then
    queues.map fun queue =>
      if queue.streamId == command.streamId then
        { queue with commands := queue.commands.push command }
      else
        queue
  else
    queues.push { streamId := command.streamId, commands := #[command] }

private def enqueueResponses (queues : Array PendingResponseQueue)
    (commands : Array OutboundCommand) : Array PendingResponseQueue :=
  commands.foldl enqueueResponse queues

private def replaceQueueHead (queue : PendingResponseQueue)
    (command? : Option OutboundCommand) : PendingResponseQueue :=
  let rest := queue.commands.extract 1 queue.commands.size
  { queue with commands := command?.map (#[·] ++ rest) |>.getD rest }

private def rotateResponseQueue (queues : Array PendingResponseQueue)
    (queue : PendingResponseQueue) : Array PendingResponseQueue :=
  let rest := queues.extract 1 queues.size
  if queue.commands.isEmpty then rest else rest.push queue

/-- Rotate flow-controlled DATA behind other streams. All frames committed
here, including complete header blocks, enter the writer as one batch. -/
private partial def flushResponses (state : State)
    (emitted : Array _root_.Http2.Frame := #[]) (blocked : Nat := 0) :
    Except Status (State × Array _root_.Http2.Frame) := do
  let some queue := state.pendingResponses[0]? | return (state, emitted)
  let some command := nextResponse? state queue |
    return ← flushResponses { state with
      pendingResponses := state.pendingResponses.extract 1 state.pendingResponses.size } emitted 0
  let credit := if command.bufferedBytes == 0 then 0 else
    (_root_.Http2.Connection.outboundCredit? state.protocol queue.streamId).getD 0
  if command.bufferedBytes > 0 && credit == 0 then
    let state := { state with pendingResponses := rotateResponseQueue state.pendingResponses queue }
    if blocked + 1 >= state.pendingResponses.size then
      return (state, emitted)
    return ← flushResponses state emitted (blocked + 1)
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
  let queue := replaceQueueHead queue remainder
  flushResponses {
    state with
    protocol := protocol
    pendingResponses := rotateResponseQueue state.pendingResponses queue
  } (emitted.append frames) 0

private def queueResponses (state : State) (commands : Array OutboundCommand) :
    Except Status (State × Array _root_.Http2.Frame) := do
  let commandBytes := commands.foldl (fun total command => total + command.bufferedBytes) 0
  if pendingResponseBytes state + commandBytes >
      state.maxPendingResponseBytes then
    throw (Status.resourceExhausted
      "HTTP/2 outbound buffer limit exceeded: peer is not consuming flow-controlled data")
  flushResponses { state with pendingResponses := enqueueResponses state.pendingResponses commands }

/-- Commit a transition and reserve its writer position under the same lock.
Only the producer at the head calls the transport, outside the state mutex
because a failed enqueue can synchronously cancel the connection. Each producer
waits for its own admission, so there is no unbounded intermediate byte queue.
A lost batch invalidates the HPACK and flow-control state of every successor. -/
private def commitWithFrames {ε α : Type} (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame → IO Unit) (frames : α → Array _root_.Http2.Frame)
    (commit : Std.AtomicT State IO (Except ε α)) :
    IO (Except ε (α × Except Status Unit)) := do
  let prepared ← stateMutex.atomically do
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
  | .ok (value, none) => pure (.ok (value, .ok ()))
  | .ok (value, some (batch, previous, admitted)) =>
      let outcome : Except Status Unit ← match ← IO.wait previous with
        | none => pure (.error (Status.internal "HTTP/2 writer admission abandoned"))
        | some (.error status) => pure (.error status)
        | some (.ok ()) =>
            try
              emit batch
              pure (.ok ())
            catch err =>
              pure (.error (Status.ofIOError err))
      stateMutex.atomically do
        modify fun state =>
          let state := { state with pendingWrites := state.pendingWrites - 1 }
          match outcome with
          | .ok () => state
          | .error _ => { state with closing := true, pendingResponses := #[] }
      admitted.resolve outcome
      pure (.ok (value, outcome))

/-- Send a batch produced by a connection-state transition in commit order.
The emitter admits to the transport FIFO and does not wait on socket IO. -/
def commitFrames (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame → IO Unit)
    (commit : Std.AtomicT State IO (Except Status (Array _root_.Http2.Frame))) :
    IO (Except Status Unit) := do
  match ← commitWithFrames stateMutex emit id commit with
  | .error status => pure (.error status)
  | .ok (_, outcome) => pure outcome

/-- One publication path for all four shapes. Until publication, the
header-time owner stays discoverable in the connection's stream table. -/
private structure PendingDispatch where
  authorization : Authorization.Committed
  owner : Cancellation
  preflight : Headers.RequestPreflight
  deadlineScheduler : Option DeadlineScheduler
  body : Option ByteArray
  closeImmediately : Bool

structure RequestStreamFeed where
  producer : MessageStream.Producer ByteArray
  messages : Array ByteArray := #[]
  error : Option Status := none
  close : Bool := false

/-- A validated custom header-authorization phase that must run after the
connection-state transition has been published.  In particular, no user IO
runs while the connection-state mutex is held. -/
private structure PendingAuthorization where
  streamId : Nat
  entry : MethodEntry
  request : RequestContext
  preflight : Headers.RequestPreflight
  scheduler : Option DeadlineScheduler
  active : ActiveAuthorization

structure SharedFrameResult where
  emitted : Array _root_.Http2.Frame := #[]
  private dispatch : Option PendingDispatch := none
  requestFeeds : Array RequestStreamFeed := #[]
  cancelDispatches : Array ActiveDispatch := #[]
  cancelAuthorizations : Array ActiveAuthorization := #[]
  private cancelOwner : Option Cancellation := none
  private cancelReason : CancellationReason := .cancelled
  private pendingAuthorization : Option PendingAuthorization := none

private def retainedDecodedRequestLimit (registry : Registry) : Nat :=
  Message.prefixLength +
    registry.maxReceiveMessageSize.getD Message.defaultMaxDecompressedSize

private def protocolDispatchForStream (state : State) (streamId : Nat) :
    Except Status (State × SharedFrameResult) := do
  let some stream := findStream? state.streams streamId
    | throw (Status.internal s!"unknown HTTP/2 stream {streamId}")
  let some authorization := stream.authorization
    | throw (Status.internal "request dispatch attempted before header authorization")
  let some preflight := stream.requestPreflight
    | throw (Status.internal "authorized request preflight was not retained")
  let some owner := stream.owner
    | throw (Status.internal "authorized request lost its cancellation owner")
  let incremental := match authorization.context.entry.shape with
    | .clientStreaming | .bidirectionalStreaming => true
    | .unary | .serverStreaming => false
  if !incremental && !stream.peerEnded then return (state, {})
  let dispatch : PendingDispatch := {
    authorization, owner, preflight, deadlineScheduler := state.deadlineScheduler,
    body := if incremental then none else some stream.body,
    closeImmediately := stream.peerEnded
  }
  pure ({ state with pendingDispatchPublications :=
    pushUniqueStreamId state.pendingDispatchPublications streamId }, { dispatch := some dispatch })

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

private def queueResponsesShared (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame -> IO Unit) (commands : Array OutboundCommand) :
    IO (Except Status Unit) := do
  commitFrames stateMutex emit do
    let state ← get
    if state.closing then
      return .error (Status.cancelled "HTTP/2 connection is closing")
    -- A reset can race response production. With zero credit, DATA would
    -- otherwise be parked before sendData could check the stream phase.
    for command in commands do
      let stream := _root_.Http2.Connection.stream? state.protocol command.streamId
      unless stream.any (·.phase.localOpen) do
        return .error (Status.cancelled "HTTP/2 response stream is closed")
    match queueResponses state commands with
    | .error status => pure (.error status)
    | .ok (state, emitted) =>
        set state
        pure (.ok emitted)

private def emitUnaryResponseShared (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame -> IO Unit) (streamId : Nat)
    (response : UnaryResponse) (gzip : Bool := false) : IO (Except Status Unit) := do
  match unaryResponseCommands streamId response gzip with
  | .error status => pure (.error status)
  | .ok commands => queueResponsesShared stateMutex emit commands

private partial def emitStreamingMessagesShared (registry : Registry)
    (stateMutex : Std.Mutex State) (emit : Array _root_.Http2.Frame -> IO Unit)
    (streamId : Nat) (stream : MessageStream ByteArray) (gzip : Bool)
    (owner : Cancellation) (deadline : Option MonoInstantNs) (runtime? : Option DeadlineRuntime) :
    Std.Async.Async (Except Status (Option Status)) := do
  match ← Registry.runPhase owner deadline stream.recv? runtime? with
  | .error status => pure (.ok (some status))
  | .ok none => pure (.ok none)
  | .ok (some data) =>
      match Message.encode (if gzip then Message.gzipped data else { data := data }) with
      | .error status => pure (.ok (some status))
      | .ok bytes =>
          match ← queueResponsesShared stateMutex emit #[.data streamId bytes false] with
          | .error status => pure (.error status)
          | .ok () =>
              emitStreamingMessagesShared registry stateMutex emit streamId stream gzip
                owner deadline runtime?

private def finishStreamingResponseShared (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame -> IO Unit) (streamId : Nat)
    (stream : MessageStream ByteArray) (status : Status)
    (trailers : _root_.Http2.Headers) (streamStatus? : Option Status) :
    Std.Async.Async (Except Status Unit) := do
  let result ← queueResponsesShared stateMutex emit
    #[.headers streamId (Headers.trailers status trailers) true]
  if streamStatus?.isSome then
    try discard <| stream.cancel.run catch _ => pure ()
  pure result

private def emitStreamingResponseShared (registry : Registry)
    (stateMutex : Std.Mutex State) (emit : Array _root_.Http2.Frame -> IO Unit)
    (streamId : Nat) (response : ServerStreamingResponse) (gzip : Bool)
    (owner : Cancellation) (deadline : Option MonoInstantNs) (runtime? : Option DeadlineRuntime) :
    Std.Async.Async (Except Status Unit) := do
  if !response.status.isOk then
    -- A non-OK final status does not erase messages already produced by a
    -- server stream.  Peek once so an actually empty error response can still
    -- use trailers-only form, while a nonempty response sends its messages
    -- before the final non-OK trailers.
    match ← Registry.runPhase owner deadline response.messages.recv? runtime? with
    | .error status =>
        let result ← queueResponsesShared stateMutex emit
          #[.headers streamId (terminalHeaders status response.metadata response.trailers) true]
        try discard <| response.messages.cancel.run catch _ => pure ()
        pure result
    | .ok none =>
        queueResponsesShared stateMutex emit
          #[.headers streamId
            (terminalHeaders response.status response.metadata response.trailers) true]
    | .ok (some firstMessage) =>
        match ← queueResponsesShared stateMutex emit
            #[.headers streamId (responseHeaders gzip response.metadata) false] with
        | .error status => pure (.error status)
        | .ok () =>
            match Message.encode
                (if gzip then Message.gzipped firstMessage else { data := firstMessage }) with
            | .error status => pure (.error status)
            | .ok bytes =>
                match ← queueResponsesShared stateMutex emit #[.data streamId bytes false] with
                | .error status => pure (.error status)
                | .ok () =>
                    match ← emitStreamingMessagesShared registry stateMutex emit streamId
                        response.messages gzip owner deadline runtime? with
                    | .error status => pure (.error status)
                    | .ok streamStatus? =>
                        finishStreamingResponseShared stateMutex emit streamId response.messages
                          (streamStatus?.getD response.status) response.trailers streamStatus?
  else
    match ← queueResponsesShared stateMutex emit
        #[.headers streamId (responseHeaders gzip response.metadata) false] with
    | .error status => pure (.error status)
    | .ok () =>
        match ← emitStreamingMessagesShared registry stateMutex emit streamId response.messages
            gzip owner deadline runtime? with
        | .error status => pure (.error status)
        | .ok streamStatus? =>
            let status := streamStatus?.getD response.status
            finishStreamingResponseShared stateMutex emit streamId response.messages status
              response.trailers streamStatus?

private def pendingDeadlineStream (state : State) (stream : StreamState) : Bool :=
  stream.deadline.isSome
    && stream.authorization.isSome
    && !containsStreamId state.pendingDispatchPublications stream.streamId
    && !state.activeDispatches.any (fun dispatch => dispatch.streamId == stream.streamId)

private def pendingDeadlineForStream? (state : State) (streamId : Nat) : Option MonoInstantNs :=
  match findStream? state.streams streamId with
  | some stream =>
      if pendingDeadlineStream state stream then stream.deadline else none
  | none => none

private def takeDeadlineChildExpiry
    (childRef : IO.Ref (Option DeadlineChild)) : IO (Option (IO Unit)) :=
  childRef.modifyGet fun child? =>
    match child? with
    | none => (none, none)
    | some child =>
        (child.expire?, some { child with cancel? := none, expire? := none })

private def cancelDeadlineChildRef
    (childRef : IO.Ref (Option DeadlineChild)) : IO Unit := do
  let cancel? ← childRef.modifyGet fun child? =>
    match child? with
    | none => (none, none)
    | some child =>
        (child.cancel?, some { child with cancel? := none, expire? := none })
  match cancel? with
  | none => pure ()
  | some cancel =>
      try
        cancel
      catch _ =>
        pure ()

private def registerDeadlineChild (childRef : IO.Ref (Option DeadlineChild))
    (scheduler? : Option DeadlineScheduler) (deadline : MonoInstantNs)
    (cancel expire : IO Unit) (join : Std.Async.Async Unit) : IO (IO Unit) := do
  childRef.set (some { cancel? := some cancel, expire? := some expire, join := join })
  let unregisterDeadline ← match scheduler? with
    | none => pure (pure ())
    | some scheduler =>
        let expireFromScheduler : IO Unit := do
          match ← takeDeadlineChildExpiry childRef with
          | none => pure ()
          | some expire => expire
        let failFromScheduler : IO Unit := cancelDeadlineChildRef childRef
        scheduler.register deadline expireFromScheduler failFromScheduler
  -- Peer/shutdown cancellation may race the scheduler registration.  Install
  -- timer release into the same one-shot cancellation callback; if that
  -- callback was already taken, release the just-published registration now.
  let cancellationOwned ← childRef.modifyGet fun child? =>
    match child? with
    | some child =>
        match child.cancel? with
        | some cancel =>
            (true, some { child with cancel? := some do unregisterDeadline; cancel })
        | none => (false, some child)
    | none => (false, none)
  unless cancellationOwned do
    unregisterDeadline
  pure do
    unregisterDeadline
    childRef.set none

private def nearerDeadline (current candidate : Option MonoInstantNs) : Option MonoInstantNs :=
  match current, candidate with
  | none, deadline => deadline
  | some current, some deadline => some (if current.nanos ≤ deadline.nanos then current else deadline)
  | some current, none => some current

/-- Earliest deadline among complete headers still waiting for the request
body. The independent scheduler normally owns these too; this value keeps the
connection event-loop timer available as a scheduler fail-safe. -/
def nextPendingDeadline? (state : State) : Option MonoInstantNs :=
  state.streams.foldl (init := none) fun nearest stream =>
    if pendingDeadlineStream state stream then
      nearerDeadline nearest stream.deadline
    else
      nearest

/-- Deadline for a connection event loop that does not have an independent
scheduler. Managed connections install that scheduler before processing input,
so racing the same absolute instant with another `Selector.sleep` only
allocates a redundant timer. -/
def nextPendingDeadlineFallback? (state : State) : Option MonoInstantNs :=
  if state.deadlineScheduler.isSome then
    none
  else
    nextPendingDeadline? state

private def terminatePendingDeadlineStream (state : State) (stream : StreamState)
    (status : Status) : Except Status (State × Array _root_.Http2.Frame) := do
  let commands ← unaryResponseCommands stream.streamId
    { status := status, data := ByteArray.empty }
  queueResponses { state with streams := removeStream state.streams stream.streamId } commands

/-- Terminate one exact pending-body generation from the independent scheduler.
The state/deadline checks make timer delivery harmless after END_STREAM, reset,
or another owner has already won. -/
private def terminatePendingDeadlineSharedWith (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame → IO Unit) (streamId : Nat)
    (expectedDeadline : MonoInstantNs) (status : Status) (requireDue : Bool) :
    IO (Except Status Unit) := do
  let result ← commitWithFrames stateMutex emit Prod.fst do
    let state ← get
    let some stream := findStream? state.streams streamId | return .ok (#[], none)
    if state.closing || !pendingDeadlineStream state stream ||
        stream.deadline != some expectedDeadline ||
        (requireDue && !expectedDeadline.expiredAt (← MonoInstantNs.now)) then
      return .ok (#[], none)
    match terminatePendingDeadlineStream state stream status with
    | .error status => pure (.error status)
    | .ok (state, frames) =>
        set state
        pure (.ok (frames, stream.owner))
  match result with
  | .error status => pure (.error status)
  | .ok ((_, owner?), outcome) =>
      if let some owner := owner? then
        discard <| owner.cancelWith (if requireDue then .deadline else .cancelled)
      pure outcome

private def reconcilePendingBodyDeadline (scheduler : DeadlineScheduler)
    (stateMutex : Std.Mutex State) (emit : Array _root_.Http2.Frame → IO Unit)
    (streamId : Nat) (deadline? : Option MonoInstantNs) : IO (IO Unit) := do
  scheduler.reconcilePendingBody streamId deadline?
    (fun deadline => do
      discard <| terminatePendingDeadlineSharedWith stateMutex emit streamId deadline
        Deadline.exceededStatus true)
    (fun deadline => do
      -- A broken connection scheduler cannot leave the call live forever.  It
      -- is an internal transport failure rather than an early deadline.
      discard <| terminatePendingDeadlineSharedWith stateMutex emit streamId deadline
        (Status.internal "deadline scheduler failed") false)

private def reconcileCurrentPendingBodyDeadline (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame → IO Unit) (streamId : Nat) : IO Unit := do
  -- Reconcile under the same lock as the observation. A concurrent reset
  -- must not erase a deadline only for a stale observation to reinstall it.
  let notify ← stateMutex.atomically do
    let state ← get
    match state.deadlineScheduler with
    | none => pure (pure ())
    | some scheduler =>
        reconcilePendingBodyDeadline scheduler stateMutex emit streamId
          (pendingDeadlineForStream? state streamId)
  notify

/-- Expire every header-authorized request whose peer has not completed its
body.  A trailers-only DEADLINE_EXCEEDED response closes the local half while
the remote half remains in drain mode until END_STREAM, preserving HTTP/2
flow-control and concurrent-stream accounting. -/
def expirePendingDeadlinesSharedWith (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame -> IO Unit) : IO (Except Status Unit) := do
  let now ← MonoInstantNs.now
  let due ← stateMutex.atomically do
    let state ← get
    pure <| state.streams.filterMap fun stream => do
      let deadline ← stream.deadline
      guard (pendingDeadlineStream state stream && deadline.expiredAt now)
      return (stream.streamId, deadline)
  for (streamId, deadline) in due do
    if let .error status ← terminatePendingDeadlineSharedWith stateMutex emit streamId deadline
        Deadline.exceededStatus true then return .error status
  return .ok ()

private def cancelStreamRef (streamCancel : IO.Ref (Option (IO Unit))) : IO Unit := do
  -- Taking the callback before invoking arbitrary user IO gives cancellation
  -- exactly-once semantics even when a late response-stream registration races
  -- connection or RST_STREAM teardown.
  match ← streamCancel.modifyGet fun cancel? => (cancel?, none) with
  | none => pure ()
  | some cancel =>
      try
        cancel
      catch _ =>
        pure ()

private def cancelResponseStreamRef (responseStreamCancel : IO.Ref (Option (IO Unit))) : IO Unit :=
  cancelStreamRef responseStreamCancel

private def cancelRequestStreamRef (requestStreamCancel : IO.Ref (Option (IO Unit))) : IO Unit := do
  cancelStreamRef requestStreamCancel

private def joinDeadlineChildRef
    (childRef : IO.Ref (Option DeadlineChild)) : Std.Async.Async Unit := do
  match ← childRef.modifyGet fun child? => (child?, none) with
  | none => pure ()
  | some child => child.join

private def joinDeadlineChildRef?
    (childRef? : Option (IO.Ref (Option DeadlineChild))) : Std.Async.Async Unit := do
  match childRef? with
  | none => pure ()
  | some childRef => joinDeadlineChildRef childRef

private def runPendingAuthorization (registry : Registry)
    (authorization : PendingAuthorization) :
    Std.Async.Async (Except Status
      (Registry.Authorization.Acceptance registry authorization.entry authorization.request)) := do
  if ← authorization.active.cancelled.get then
    pure (.error (Status.cancelled "request authorization cancelled"))
  else
    let owner := authorization.active.owner
    let due : BaseIO Bool := do
      let some deadline := authorization.request.deadline | return false
      return deadline.expiredAt (← MonoInstantNs.now)
    if ← due then
      discard <| owner.cancelWith .deadline
      return .error Deadline.exceededStatus
    let result ← if let some decision := registry.authorizePure? authorization.entry authorization.request then
        pure decision
      else match authorization.request.deadline with
      | some _ =>
          let runtime : DeadlineRuntime := {
            externalTimer := authorization.scheduler.isSome,
            registerTask := fun deadline cancel expire join => do
              let unregister ← registerDeadlineChild
                authorization.active.deadlineChild authorization.scheduler
                deadline cancel expire join
              if ← authorization.active.cancelled.get then
                cancelDeadlineChildRef authorization.active.deadlineChild
              pure unregister
          }
          Registry.runPhase owner authorization.request.deadline
            (registry.authorizeRequestHeadersCertified authorization.entry authorization.request)
            (some runtime)
      | none => do
          let task ← IO.asTask do
            try
              registry.authorizeRequestHeadersCertified authorization.entry authorization.request |>.run
            catch error =>
              pure (.error (Status.ofIOError error))
          let join : Std.Async.Async Unit := do
            try
              discard <| Std.Async.Async.ofAsyncTask task
            catch _ =>
              pure ()
          authorization.active.deadlineChild.set (some {
            cancel? := some (IO.cancel task),
            expire? := none,
            join := join
          })
          if ← authorization.active.cancelled.get then
            cancelDeadlineChildRef authorization.active.deadlineChild
          let result ← try
              Std.Async.Async.ofAsyncTask task
            catch error =>
              pure (.error (Status.ofIOError error))
          authorization.active.deadlineChild.set none
          pure result
    if ← due then
      discard <| owner.cancelWith .deadline
      return .error Deadline.exceededStatus
    match result with
    | .error status => pure (.error status)
    | .ok ⟨.reject status, _⟩ => pure (.error status)
    | .ok ⟨.accept handler, accepted⟩ => pure (.ok ⟨handler, accepted⟩)

private def retirePendingAuthorization (stateMutex : Std.Mutex State)
    (authorization : PendingAuthorization) : IO Unit := do
  stateMutex.atomically do
    modify fun state => {
      state with
      activeAuthorizations := removeActiveAuthorizationsForStream
        state.activeAuthorizations authorization.streamId
    }

private def prepareProtocolAuthorization (registry : Registry) (state : State)
    (streamId : Nat) (metadata : _root_.Http2.Headers) (endStream : Bool)
    (receivedAt : MonoInstantNs) : IO (Except Status (State × SharedFrameResult)) := do
  match Transport.preflightRequest registry metadata with
  | .rejectHttp statusCode =>
      match queueResponses state (httpStatusCommands streamId statusCode) with
      | .error status => pure (.error status)
      | .ok (state, emitted) => pure (.ok (state, { emitted := emitted }))
  | .rejectGrpc status =>
      match unaryResponseCommands streamId { status := status, data := ByteArray.empty } with
      | .error status => pure (.error status)
      | .ok commands =>
          match queueResponses state commands with
          | .error status => pure (.error status)
          | .ok (state, emitted) => pure (.ok (state, { emitted := emitted }))
  | .accept entry preflight =>
      let deadline ← Deadline.fromTimeoutAt? preflight.timeout (some receivedAt)
      let owner ← Cancellation.create
      let request : RequestContext := {
        method := preflight.method, metadata, timeout := preflight.timeout,
        deadline, cancellation := owner.signal
      }
      let cancelled ← IO.mkRef false
      let deadlineChild ← IO.mkRef (none : Option DeadlineChild)
      let active : ActiveAuthorization := {
        streamId := streamId,
        ticket := state.nextAuthorizationTicket,
        owner, cancelled,
        deadlineChild := deadlineChild
      }
      let stream : StreamState := {
        streamId := streamId,
        owner := some owner,
        peerEnded := endStream,
        requestMetadata := some metadata,
        authorizationTicket := some state.nextAuthorizationTicket,
        requestPreflight := some preflight,
        endHeadersReceivedAt := some receivedAt,
        deadline := deadline
      }
      let authorization : PendingAuthorization := {
        streamId := streamId,
        entry := entry,
        request, preflight,
        scheduler := state.deadlineScheduler,
        active := active
      }
      pure (.ok ({
        state with
        streams := replaceStream state.streams stream,
        activeAuthorizations := state.activeAuthorizations.push active
        nextAuthorizationTicket := state.nextAuthorizationTicket + 1
      }, { pendingAuthorization := some authorization }))

private def commitProtocolAuthorization (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame → IO Unit)
    (authorization : PendingAuthorization) {registry : Registry}
    (decision : Except Status
      (Registry.Authorization.Acceptance registry authorization.entry authorization.request)) :
    IO (Except Status (SharedFrameResult × Except Status Unit)) := do
  commitWithFrames stateMutex emit SharedFrameResult.emitted do
    let state ← get
    let owned := state.activeAuthorizations.any fun active =>
      active.streamId == authorization.streamId && active.ticket == authorization.active.ticket
    let cancelled ← authorization.active.cancelled.get
    if state.closing || !owned || cancelled then
      pure (.ok {})
    else
      let state := {
        state with
        activeAuthorizations := removeActiveAuthorizationsForStream
          state.activeAuthorizations authorization.streamId
      }
      match findStream? state.streams authorization.streamId with
      | none =>
          set state
          pure (.ok {})
      | some stream =>
          match decision with
          | .error status =>
              match unaryResponseCommands authorization.streamId
                  { status := status, data := ByteArray.empty } with
              | .error status => pure (.error status)
              | .ok commands =>
                  match queueResponses
                      { state with streams := removeStream state.streams authorization.streamId }
                      commands with
                  | .error status => pure (.error status)
                  | .ok (state, emitted) =>
                      set state
                      pure (.ok { emitted := emitted })
          | .ok acceptance =>
              let context : Authorization.Context := {
                streamId := authorization.streamId, ticket := authorization.active.ticket,
                registry, entry := authorization.entry, request := authorization.request
              }
              let observation : Authorization.CommitObservation := {
                closing := state.closing, owned, cancelled,
                streamTicket := stream.authorizationTicket, metadata := stream.requestMetadata
              }
              let some committed := Authorization.commit? context acceptance observation
                | set state; pure (.ok {})
              let stream := { stream with
                authorization := some committed }
              let state := { state with streams := replaceStream state.streams stream }
              match protocolDispatchForStream state authorization.streamId with
              | .error status => pure (.error status)
              | .ok (state, result) =>
                  set state
                  pure (.ok result)

private def cancelResponseStream (dispatch : ActiveDispatch) : IO Unit :=
  cancelResponseStreamRef dispatch.responseStreamCancel

private def cancelRequestStream (dispatch : ActiveDispatch) : IO Unit :=
  cancelRequestStreamRef dispatch.requestStreamCancel

private def signalDispatches (dispatches : Array ActiveDispatch) (reason : CancellationReason) : IO Unit := do
  -- A timed dispatch suspends on a child-task completion promise, so cancelling
  -- only its outer task cannot wake it.  Signal the exact child first; its
  -- completion resolves the race and lets the retained outer owner retire.
  for dispatch in dispatches do
    discard <| dispatch.owner.cancelWith reason
    match dispatch.deadlineChild with
    | none => pure ()
    | some childRef => cancelDeadlineChildRef childRef
  for dispatch in dispatches do
    IO.cancel dispatch.task

/-- Finish cancellation of an already-signalled detached set while retaining
exact ownership in the calling connection task. An uncooperative handler or
callback parks its registered connection owner instead of becoming detached
work. -/
private def finishDispatchCancellationOwned (dispatches : Array ActiveDispatch) :
    Std.Async.Async Unit := do
  for dispatch in dispatches do
    cancelRequestStream dispatch
    cancelResponseStream dispatch
  for dispatch in dispatches do
    try
      Std.Async.Async.ofAsyncTask dispatch.task
    catch _ =>
      pure ()
  -- Cancellation can make the outer dispatch finish before its suspended
  -- deadline race resumes.  Join the separately retained child as well, so a
  -- handler can never outlive the connection/stream owner that cancelled it.
  for dispatch in dispatches do
    match dispatch.deadlineChild with
    | none => pure ()
    | some childRef => joinDeadlineChildRef childRef

private def signalAuthorizations (authorizations : Array ActiveAuthorization)
    (reason : CancellationReason) : IO Unit := do
  for authorization in authorizations do
    discard <| authorization.owner.cancelWith reason
    cancelDeadlineChildRef authorization.deadlineChild

private def finishAuthorizationCancellationOwned
    (authorizations : Array ActiveAuthorization) : Std.Async.Async Unit := do
  for authorization in authorizations do
    try
      joinDeadlineChildRef authorization.deadlineChild
    catch _ =>
      pure ()

/-- Unbounded so that feeding inbound messages from the connection loop never
blocks on a slow handler (one stalled stream must not stall the connection).
Memory stays bounded by HTTP/2 stream flow control: the peer can have at most
one stream window of unconsumed payload in flight per stream, because the
stream window is only credited back as the handler consumes messages. -/
private def runGrpcPipe : IO (Except Status (MessageStream.Producer ByteArray)) :=
  (MessageStream.pipe (α := ByteArray) (capacity := none)).run

private def feedRequestStream (feed : RequestStreamFeed) : IO (Except Status Unit) := do
  for message in feed.messages do
    match ← (feed.producer.send message).run with
    | .ok () => pure ()
    | .error status =>
        -- This feed may have been prepared before the handler withdrew its
        -- input stream. A closed pipe discards this stream's remaining batch.
        if status.code == .cancelled then return .ok ()
        return .error status
  match feed.error with
  | some status =>
      -- Reset and stream-error handling first cancels and joins the dispatch
      -- that owns this producer.  Its cancellation may therefore close the
      -- pipe before this best-effort terminal notification runs.  That is an
      -- idempotent stream-local outcome, not a connection-level application
      -- failure.
      match ← feed.producer.fail status with
      | .ok () | .error _ => pure (.ok ())
  | none =>
      if feed.close then
        feed.producer.close.run
      else
        pure (.ok ())

/-- HTTP/2 commits the whole chunk before returning events. A later frame
may already have closed the stream and pruned its protocol record. -/
private def protocolStreamClosed (state : State) (streamId : Nat) : Bool :=
  match _root_.Http2.Connection.stream? state.protocol streamId with
  | some stream => stream.phase == .closed
  | none => true

private def abortStreamShared (stateMutex : Std.Mutex State) (emit : Array _root_.Http2.Frame -> IO Unit)
    (streamId : Nat) (code : _root_.Http2.ErrorCode) : IO Unit := do
  discard <| commitFrames stateMutex emit do
    let state ← get
    if state.closing then return .ok #[]
    let reset := if protocolStreamClosed state streamId then
        Except.ok (state.protocol, none)
      else
        _root_.Http2.Connection.resetStream state.protocol streamId code
    match reset with
    | .error error => pure (.error (Status.ofHttp2Error error))
    | .ok (protocol, reset?) =>
        set {
          state with
          protocol := protocol,
          streams := removeStream state.streams streamId,
          activeRequestStreams := removeActiveRequestStream state.activeRequestStreams streamId,
          pendingResponses := removePendingResponsesForStream state.pendingResponses streamId
        }
        pure (.ok reset?.toArray)

/-- A deliberate connection/stream teardown has already selected the wire-level
error (or received one from the peer). In that case task cancellation performs
bookkeeping only; an unrelated INTERNAL_ERROR reset would contradict it. -/
private def abortStreamSharedUnlessCancelled (cancelled : IO.Ref Bool)
    (stateMutex : Std.Mutex State) (emit : Array _root_.Http2.Frame -> IO Unit)
    (streamId : Nat) (code : _root_.Http2.ErrorCode) : IO Unit := do
  unless ← cancelled.get do
    abortStreamShared stateMutex emit streamId code

/-- Pure half of credit-on-consume: pop the next deferred per-message credit
and put exactly that many bytes back into the stream's receive window.  The
returned amount is what the peer's WINDOW_UPDATE must carry. -/
private def grantProtocolRequestStreamCredit (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame -> IO Unit) (streamId : Nat) : IO (Except Status Unit) := do
  commitFrames stateMutex emit do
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

/-- Publish a single gated handler task for every shape. The gate is
resolved only after the exact task is visible to reset and shutdown. -/
private def spawnDispatch (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame → IO Unit) (dispatch : PendingDispatch) :
    Std.Async.Async (Except Status Unit) := do
  let authorization := dispatch.authorization
  let registry := authorization.context.registry
  let streamId := authorization.context.streamId
  let deadline := authorization.context.request.deadline
  let owner := dispatch.owner
  let cancelled ← IO.mkRef false
  let registered : IO.Promise (Option (Authorization.Publication authorization)) ← IO.Promise.new
  let producer? ← match dispatch.body with
    | some _ => pure none
    | none =>
        match ← runGrpcPipe with
        | .ok producer => pure (some producer)
        | .error status => return .error status
  let requestStreamCancel ← IO.mkRef (producer?.map fun producer => (discard <| producer.cancel.run : IO Unit))
  let responseStreamCancel ← IO.mkRef (none : Option (IO Unit))
  let input : Registry.Input := match producer? with
    | none => .body (dispatch.body.getD .empty)
    | some producer =>
        let stream := protocolCreditingRequestStream stateMutex emit streamId producer.stream
        .stream { stream with cancel := ExceptT.mk do
          stateMutex.atomically do
            modify fun state => { state with
              activeRequestStreams := removeActiveRequestStream state.activeRequestStreams streamId }
          cancelRequestStreamRef requestStreamCancel
          pure (.ok ()) }
  let deadlineChild? ← if deadline.isSome then some <$> IO.mkRef (none : Option DeadlineChild)
    else pure none
  let deadlineRuntime? ← match deadlineChild? with
    | none => pure none
    | some deadlineChild =>
        let deadlineScheduler? := dispatch.deadlineScheduler
        pure (some {
          externalTimer := deadlineScheduler?.isSome,
          registerTask := fun deadline cancel expire join => do
            let unregister ← registerDeadlineChild deadlineChild deadlineScheduler?
              deadline cancel expire join
            if ← cancelled.get then
              cancelDeadlineChildRef deadlineChild
            pure unregister
        })
  let registerResponseStream (stream : MessageStream ByteArray) :
      IO (MessageStream ByteArray) := do
    let cancel : IO Unit := do
      discard <| stream.cancel.run
    responseStreamCancel.set (some cancel)
    if ← cancelled.get then
      cancelResponseStreamRef responseStreamCancel
    pure {
      stream with
      cancel := ExceptT.mk do
        cancelResponseStreamRef responseStreamCancel
        pure (.ok ())
    }
  let finish (outputCommitted : Bool) : Std.Async.Async Unit := do
    joinDeadlineChildRef? deadlineChild?
    cancelRequestStreamRef requestStreamCancel
    stateMutex.atomically do
      let state ← get
      let state := {
        state with
        activeRequestStreams := removeActiveRequestStream state.activeRequestStreams streamId,
        activeDispatches := removeActiveDispatchesForStream
          state.activeDispatches streamId
      }
      let state :=
        if outputCommitted then
          state
        else
          { state with pendingResponses :=
              removePendingResponsesForStream state.pendingResponses streamId }
      let state := { state with streams := removeStream state.streams streamId }
      set state
  let gzip := registry.enableResponseCompression && dispatch.preflight.clientAcceptsGzip
  let execute (admission : Authorization.Admission authorization) : Std.Async.Async (Except Status Unit) := do
    let invocation : Authorization.Invocation := {
      committed := authorization, admission, input, preflight := dispatch.preflight }
    let result ← Registry.runPhase owner deadline invocation.run deadlineRuntime? Registry.Response.cancel
    match result with
    | .error status => emitUnaryResponseShared stateMutex emit streamId { status }
    | .ok (.unary response) => emitUnaryResponseShared stateMutex emit streamId response gzip
    | .ok (.streaming response) =>
        let messages ← registerResponseStream response.messages
        emitStreamingResponseShared registry stateMutex emit streamId
          { response with messages } gzip owner deadline deadlineRuntime?
  let task ← Std.Async.Async.toIO <| Authorization.runGated authorization registered cancelled fun admission => do
    let result ← try execute admission catch error => pure (.error (Status.ofIOError error))
    match result with
    | .ok () => finish true
    | .error _ =>
        discard <| owner.cancelWith .cancelled
        cancelResponseStreamRef responseStreamCancel
        finish false
        abortStreamSharedUnlessCancelled cancelled stateMutex emit streamId .internalError
  let published ← stateMutex.atomically do
    let state ← get
    let ownsPublication := containsStreamId state.pendingDispatchPublications streamId
    let state := { state with
      streams := removeStream state.streams streamId
      pendingDispatchPublications := removeStreamId state.pendingDispatchPublications streamId
    }
    match Authorization.publication? authorization state.closing ownsPublication with
    | none =>
        set state
        pure none
    | some publication =>
        let activeDispatch : ActiveDispatch := {
          streamId, owner, task, cancelled, requestStreamCancel, responseStreamCancel,
          deadlineChild := deadlineChild?
        }
        let activeRequestStreams := match producer? with
          | none => state.activeRequestStreams
          | some producer =>
              if dispatch.closeImmediately then state.activeRequestStreams
              else state.activeRequestStreams.push {
                streamId, producer, usesGzip := dispatch.preflight.requestUsesGzip }
        set { state with
          activeDispatches := state.activeDispatches.push activeDispatch,
          activeRequestStreams }
        pure (some publication)
  registered.resolve published
  unless published.isSome do
    try Std.Async.Async.ofAsyncTask task catch _ => pure ()
    cancelRequestStreamRef requestStreamCancel
    return .ok ()
  if dispatch.closeImmediately then
    if let some producer := producer? then return ← producer.close.run
  pure (.ok ())

private def signalPending (streams : Array StreamState) (reason : CancellationReason) : IO Unit := do
  for stream in streams do
    if let some owner := stream.owner then discard <| owner.cancelWith reason

def signalCancelActiveShared (stateMutex : Std.Mutex State)
    (reason : CancellationReason := .disconnected) : IO Unit := do
  let (dispatches, authorizations, streams) ← stateMutex.atomically do
    let state ← get
    for dispatch in state.activeDispatches do
      dispatch.cancelled.set true
    for authorization in state.activeAuthorizations do
      authorization.cancelled.set true
    set { state with closing := true }
    pure (state.activeDispatches, state.activeAuthorizations, state.streams)
  -- This entry point is safe for shutdown/error callbacks: it never enters
  -- arbitrary MessageStream.cancel IO and never waits for a handler.
  signalPending streams reason
  signalAuthorizations authorizations reason
  signalDispatches dispatches reason

def cancelActiveSharedOwned (stateMutex : Std.Mutex State)
    (reason : CancellationReason := .disconnected) : Std.Async.Async State := do
  let (state, dispatches, authorizations, requestStreams, scheduler?, streams) ← stateMutex.atomically do
    let state ← get
    let dispatches := state.activeDispatches
    let authorizations := state.activeAuthorizations
    let requestStreams := state.activeRequestStreams
    let streams := state.streams
    let scheduler? := state.deadlineScheduler
    for dispatch in dispatches do
      dispatch.cancelled.set true
    for authorization in authorizations do
      authorization.cancelled.set true
    let state := {
      state with
      closing := true,
      streams := #[],
      activeRequestStreams := #[],
      activeDispatches := #[],
      activeAuthorizations := #[],
      pendingDispatchPublications := #[],
      pendingResponses := #[],
      deadlineScheduler := none
    }
    set state
    pure (state, dispatches, authorizations, requestStreams, scheduler?, streams)
  -- Wake every deadline/authorization race before joining any arbitrary user
  -- callback.  A callback may be uncooperative, but no other owned phase is
  -- left waiting merely because it was signalled later in the loop.
  signalPending streams reason
  signalAuthorizations authorizations reason
  signalDispatches dispatches reason
  -- The scheduler is infrastructure, not arbitrary user IO. Retire it after
  -- every child has been signalled but before joining callbacks that may be
  -- uncooperative, so teardown never leaks the shared timer task.
  match scheduler? with
  | none => pure ()
  | some scheduler => scheduler.shutdown
  finishDispatchCancellationOwned dispatches
  finishAuthorizationCancellationOwned authorizations
  -- Streaming dispatches own their producer cancellation through
  -- requestStreamCancel. Retain ownership for any defensive orphan as well.
  for requestStream in requestStreams do
    unless dispatches.any (fun dispatch => dispatch.streamId == requestStream.streamId) do
      discard <| requestStream.producer.cancel.run
  pure state

private def finishSharedFrameResult (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame -> IO Unit) (result : SharedFrameResult)
    (emitResult : Except Status Unit := .ok ()) :
    Std.Async.Async (Except Status Unit) := do
  -- Always join cleanup, even if the transport failed while publishing
  -- the rejection. Cancellation flags were set under the state mutex.
  if let some owner := result.cancelOwner then discard <| owner.cancelWith result.cancelReason
  signalAuthorizations result.cancelAuthorizations result.cancelReason
  signalDispatches result.cancelDispatches result.cancelReason
  finishDispatchCancellationOwned result.cancelDispatches
  -- Authorization retains a single original owner from prepare through
  -- retire. A concurrent reset only signals that owner: stealing its join
  -- handle here could let the original owner retire the active marker while
  -- this task was still waiting on an uncooperative child.
  match emitResult with
  | .error status => pure (.error status)
  | .ok () =>
      for feed in result.requestFeeds do
        match ← feedRequestStream feed with
        | .ok () => pure ()
        | .error status => return .error status
      match result.dispatch with
      | some dispatch => spawnDispatch stateMutex emit dispatch
      | none => pure (.ok ())

private def aggregateRequestWireLimit (registry : Registry) : Nat :=
  retainedDecodedRequestLimit registry

private def retainedDecodedMessageBytes (registry : Registry) (usesGzip : Bool)
    (messages : Array Message) : Except Status Nat :=
  messages.foldlM (init := 0) fun total message => do
    let message ← Message.decompress usesGzip
      (registry.maxReceiveMessageSize.getD Message.defaultMaxDecompressedSize) message
    pure (total + Message.prefixLength + message.data.size)

private def rejectAggregateRequest (state : State) (streamId : Nat) (status : Status) :
    Except Status (State × SharedFrameResult) := do
  let commands ← unaryResponseCommands streamId {
    status := status
    data := ByteArray.empty
  }
  let cancelOwner := (findStream? state.streams streamId).bind (·.owner)
  let (state, emitted) ← queueResponses
    { state with streams := removeStream state.streams streamId }
    (commands.push (.reset streamId .enhanceYourCalm))
  pure (state, { emitted, cancelOwner })

private def rejectActiveRequest (state : State) (streamId : Nat) (status : Status) :
    Except Status (State × SharedFrameResult) := do
  -- An incremental handler may already have sent the initial response headers.
  -- Its rejection must then be trailers, without a second :status pseudo-header.
  let sentHeaders := (_root_.Http2.Connection.stream? state.protocol streamId)
    |>.any (fun stream => stream.sentHeaders)
  let commands ← if sentHeaders then
      pure #[.headers streamId (Headers.trailers status) true]
    else
      unaryResponseCommands streamId { status := status, data := ByteArray.empty }
  let dispatches := activeDispatchesForStream state.activeDispatches streamId
  let base := {
    state with
    streams := removeStream state.streams streamId,
    activeRequestStreams := removeActiveRequestStream state.activeRequestStreams streamId,
    activeDispatches := removeActiveDispatchesForStream state.activeDispatches streamId,
    pendingDispatchPublications := removeStreamId state.pendingDispatchPublications streamId,
    pendingResponses := removePendingResponsesForStream state.pendingResponses streamId
  }
  -- A reset must follow the rejection even if an earlier response batch is
  -- still awaiting writer admission.
  let (state, emitted) ← queueResponses base (commands.push (.reset streamId .enhanceYourCalm))
  pure (state, { emitted, cancelDispatches := dispatches })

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
            rejectActiveRequest state streamId status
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
          let limit := aggregateRequestWireLimit registry
          if stream.body.size + bytes.size > limit then
            rejectAggregateRequest state streamId <| Status.resourceExhausted
              s!"gRPC aggregate request exceeds configured wire buffer limit {limit}"
          else
            match Message.decodeChunkWithLimit registry.maxReceiveMessageSize
                stream.decodeState bytes with
            | .error status => rejectAggregateRequest state streamId status
            | .ok decoded =>
                let preflight ← match stream.requestPreflight with
                  | some preflight => pure preflight
                  | none => throw (Status.internal
                      "request DATA arrived before gRPC header preflight completed")
                match retainedDecodedMessageBytes registry preflight.requestUsesGzip
                    decoded.messages with
                | .error status => rejectAggregateRequest state streamId status
                | .ok addedDecodedBytes =>
                    let retainedDecodedBytes :=
                      stream.retainedDecodedBytes + addedDecodedBytes
                    let decodedLimit := retainedDecodedRequestLimit registry
                    if retainedDecodedBytes > decodedLimit then
                      rejectAggregateRequest state streamId <| Status.resourceExhausted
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

private def cancelProtocolStream (state : State) (streamId : Nat) (message : String) :
    State × SharedFrameResult :=
  let dispatches := activeDispatchesForStream state.activeDispatches streamId
  let authorizations := activeAuthorizationsForStream state.activeAuthorizations streamId
  let feed := (findActiveRequestStream? state.activeRequestStreams streamId).map fun active =>
    ({ producer := active.producer,
       error := some (Status.cancelled message) } : RequestStreamFeed)
  ({
    state with
    streams := removeStream state.streams streamId,
    activeRequestStreams := removeActiveRequestStream state.activeRequestStreams streamId,
    activeDispatches := removeActiveDispatchesForStream state.activeDispatches streamId,
    activeAuthorizations := removeActiveAuthorizationsForStream state.activeAuthorizations streamId,
    pendingDispatchPublications := removeStreamId state.pendingDispatchPublications streamId,
    pendingResponses := removePendingResponsesForStream state.pendingResponses streamId
  }, {
    requestFeeds := feed.map (#[·]) |>.getD #[],
    cancelDispatches := dispatches,
    cancelOwner := (findStream? state.streams streamId).bind (·.owner),
    cancelReason := .peerReset,
    cancelAuthorizations := authorizations
  })

private def processProtocolHeaderEvent (registry : Registry) (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame -> IO Unit) (streamId : Nat)
    (metadata : _root_.Http2.Headers) (endStream trailers : Bool) (receivedAt : MonoInstantNs) :
    Std.Async.Async (Except Status Unit) := do
  let prepared ← commitWithFrames stateMutex emit SharedFrameResult.emitted do
    let state ← get
    if state.closing || protocolStreamClosed state streamId then
      pure (Except.ok ({} : SharedFrameResult))
    else if trailers then
      match completeProtocolRequest state streamId with
      | .error status => pure (Except.error status)
      | .ok (state, result) =>
          set state
          pure (Except.ok result)
    else
      match ← prepareProtocolAuthorization registry state streamId metadata endStream receivedAt with
      | .error status => pure (Except.error status)
      | .ok (state, result) =>
          set state
          pure (Except.ok result)
  match prepared with
  | .error status => pure (.error status)
  | .ok (result, outcome) =>
      match result.pendingAuthorization with
      | none =>
          if trailers then reconcileCurrentPendingBodyDeadline stateMutex emit streamId
          finishSharedFrameResult stateMutex emit result outcome
      | some authorization =>
          let outcome ← try
            let decision ← runPendingAuthorization registry authorization
            match ← commitProtocolAuthorization stateMutex emit authorization decision with
            | .error status => pure (.error status)
            | .ok (resolved, sent) =>
                reconcileCurrentPendingBodyDeadline stateMutex emit authorization.streamId
                finishSharedFrameResult stateMutex emit resolved sent
          catch error =>
            cancelDeadlineChildRef authorization.active.deadlineChild
            pure (.error (Status.ofIOError error))
          try joinDeadlineChildRef authorization.active.deadlineChild catch _ => pure ()
          retirePendingAuthorization stateMutex authorization
          pure outcome

private def processProtocolEventShared (registry : Registry) (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame -> IO Unit) (receivedAt : MonoInstantNs) :
    _root_.Http2.Connection.Event → Std.Async.Async (Except Status Unit)
  | .headers streamId metadata endStream trailers =>
      processProtocolHeaderEvent registry stateMutex emit streamId metadata endStream trailers receivedAt
  | .data streamId bytes endStream => do
      let result ← commitWithFrames stateMutex emit SharedFrameResult.emitted do
        let state ← get
        if state.closing || protocolStreamClosed state streamId then
          pure (Except.ok ({} : SharedFrameResult))
        else
          match processProtocolDataEvent registry state streamId bytes endStream with
          | .error status => pure (Except.error status)
          | .ok (state, result) =>
              for dispatch in result.cancelDispatches do dispatch.cancelled.set true
              set state
              pure (Except.ok result)
      match result with
      | .error status => pure (.error status)
      | .ok (result, outcome) => do
          reconcileCurrentPendingBodyDeadline stateMutex emit streamId
          finishSharedFrameResult stateMutex emit result outcome
  | .reset streamId _ => do
      let result ← stateMutex.atomically do
        let state ← get
        let (state, result) := cancelProtocolStream state streamId "request stream reset by peer"
        for dispatch in result.cancelDispatches do dispatch.cancelled.set true
        for authorization in result.cancelAuthorizations do authorization.cancelled.set true
        set state
        pure result
      reconcileCurrentPendingBodyDeadline stateMutex emit streamId
      finishSharedFrameResult stateMutex emit result
  | .streamError streamId _ message => do
      let result ← stateMutex.atomically do
        let state ← get
        let (state, result) := cancelProtocolStream state streamId message
        for dispatch in result.cancelDispatches do dispatch.cancelled.set true
        for authorization in result.cancelAuthorizations do authorization.cancelled.set true
        set state
        pure result
      reconcileCurrentPendingBodyDeadline stateMutex emit streamId
      finishSharedFrameResult stateMutex emit result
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

private def flushProtocolResponsesShared (stateMutex : Std.Mutex State)
    (emit : Array _root_.Http2.Frame -> IO Unit) : IO (Except Status Unit) := do
  commitFrames stateMutex emit do
    let state ← get
    if state.closing then return .ok #[]
    match flushResponses state with
    | .error status => pure (Except.error status)
    | .ok (state, frames) =>
        set state
        pure (Except.ok frames)

def processBytesSharedWithOwned (registry : Registry) (stateMutex : Std.Mutex State)
    (chunk : ByteArray)
    (emit : Array _root_.Http2.Frame -> IO Unit) : Std.Async.Async (Except ProcessError Unit) := do
  let receivedAt ← MonoInstantNs.now
  let processed ← commitWithFrames stateMutex emit Prod.fst do
    let state ← get
    if state.closing then
      pure (Except.ok (#[], #[], none))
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
          pure (Except.ok (result.outbound, result.events, result.error?))
  match processed with
  | .error error => pure (.error error)
  | .ok ((_, events, terminalError?), outcome) =>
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

def expirePendingDeadlinesEncodedSharedWith (stateMutex : Std.Mutex State)
    (emit : ByteArray -> IO Unit) : IO (Except Status Unit) :=
  expirePendingDeadlinesSharedWith stateMutex (emitEncoded emit)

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
