module

public import Std.Async.Timer
public import Std.Sync.CancellationToken
public import Grpc.Clock

public section

/-!
Callback-safe selection for Lean 4.35. A winning promise can synchronously run
unregistration, including on the very event which won. Only detach or enqueue
under the event's mutex. Resolve after releasing it, even for late registration.
-/

namespace Grpc.Internal

open Std.Async

private inductive State (α : Type) where
  | pending (waiters : List (Waiter α))
  | resolved (value : α)

/-- A sticky broadcast with removable selector registrations. -/
structure OneShot (α : Type) where
  private mk ::
  private state : Std.Mutex (State α)

namespace OneShot

def new : BaseIO (OneShot α) := do
  return .mk (← Std.Mutex.new (.pending []))

def peek? (event : OneShot α) : BaseIO (Option α) :=
  event.state.atomically do
    match ← get with
    | .pending _ => return none
    | .resolved value => return some value

private def deliver (waiter : Waiter α) (value : α) : BaseIO Unit :=
  waiter.race (pure ()) fun promise => promise.resolve (.ok value)

/-- Only the first publisher wins. No callbacks run under the state lock. -/
def resolve (event : OneShot α) (value : α) : BaseIO Bool := do
  let some waiters ← event.state.atomically do
      match ← get with
      | .resolved _ => return none
      | .pending waiters =>
        set (State.resolved value)
        return some waiters
    | return false
  for waiter in waiters do deliver waiter value
  return true

def selector (event : OneShot α) : Selector α where
  tryFn := do event.peek?
  registerFn waiter := do
    let ready ← event.state.atomically do
      match ← get with
      | .resolved value => return some value
      | .pending waiters =>
        unless ← waiter.checkFinished do
          set (State.pending (waiter :: waiters))
        return none
    if let some value := ready then deliver waiter value
  unregisterFn := do
    event.state.atomically do
      if let .pending waiters ← get then
        set (State.pending (← waiters.filterM fun w => return !(← w.checkFinished)))

def wait (event : OneShot α) : Async α :=
  Selectable.one #[.case event.selector pure]

/-- For a short trusted ownership transition only. The action must neither
wait nor run callbacks nor acquire this event's lock again. -/
def linearizeIfPending (event : OneShot α) (action : IO β) : IO (Option β) :=
  event.state.atomically do
    match ← get with
    | .resolved _ => return none
    | .pending _ => return some (← action)

def registeredWaiters (event : OneShot α) : BaseIO Nat :=
  event.state.atomically do
    match ← get with
    | .pending waiters => return waiters.length
    | .resolved _ => return 0

end OneShot

/-- Compute one monotonic budget for a whole operation, including any
number of observations made along the way. -/
def deadlineAfterMs (timeoutMs : Option Nat) : BaseIO (Option MonoInstantNs) := do
  let some ms := timeoutMs | return none
  return some ((← MonoInstantNs.now).add (.ofMilliseconds ms))

/-- Observe a reusable selector against an absolute deadline. Native timers
are relative, can wake early and have a finite range. Recheck the clock
after every timer wake. At the bound, accept an already available result. -/
def selectUntil (ready : Selector α) (deadline? : Option MonoInstantNs) : Async (Option α) := do
  let some deadline := deadline?
    | return some (← Selectable.one #[.case ready pure])
  repeat
    let delay := deadline.remainingAt (← MonoInstantNs.now)
    if delay.nanos == 0 then return ← ready.tryFn
    let timer ← Selector.sleep (Std.Time.Millisecond.Offset.ofNat delay.timerChunkMs)
    if let some result ← Selectable.one #[
        .case ready fun value => pure (some value),
        .case timer fun _ => pure none ] then
      return some result

/-- One completion registration for the lifetime of an exact task. A
timeout removes only its own OneShot waiter. It never cancels the shared
task or leaves a new chained continuation attached to it. -/
structure RetainedTask (α : Type) where
  private mk ::
  task : Task α
  private completed : OneShot Unit

namespace RetainedTask

def new (task : Task α) : BaseIO (RetainedTask α) := do
  let completed ← OneShot.new
  BaseIO.chainTask task (sync := true) fun _ => discard <| completed.resolve ()
  return .mk task completed

def selector (owner : RetainedTask α) : Selector Unit :=
  owner.completed.selector

def waitUntil (owner : RetainedTask α) (deadline : Option MonoInstantNs) : Async Bool := do
  if ← IO.hasFinished owner.task then return true
  if (← selectUntil owner.selector deadline).isSome then return true
  return ← IO.hasFinished owner.task

def registeredWaiters (owner : RetainedTask α) : BaseIO Nat :=
  owner.completed.registeredWaiters

end RetainedTask

/-- Single bounded observation of a fresh transport operation. Store a
RetainedTask on the owner when observation can be repeated. -/
def waitTaskWithin (task : Task α) (timeoutMs : Nat) : Async Bool := do
  if ← IO.hasFinished task then return true
  let deadline ← deadlineAfterMs (some timeoutMs)
  (← RetainedTask.new task).waitUntil deadline

/-- Best-effort retirement for a transport operation with one cleanup
owner. Observe any error as completion. On timeout request cooperative
cancellation. A native write may still hold the socket until it settles.
Never use this to abandon a task that owns application cleanup. -/
def retireTaskWithin (task : AsyncTask α) (timeoutMs : Nat) : Async Unit := do
  if ← waitTaskWithin task timeoutMs then
    discard <| Async.ofTask task
  else
    IO.cancel task

/-- A reusable broadcast for a predicate protected by another lock. Obtain
the next event before checking the predicate. Notify after changing state
and releasing its lock. A racing change is either visible to the check or
recorded on the subscribed event. -/
structure StateChange where
  private mk ::
  private pending : IO.Ref (Option (OneShot Unit))

namespace StateChange

def new : BaseIO StateChange := do
  return .mk (← IO.mkRef none)

private def subscribe (change : StateChange) : BaseIO (OneShot Unit) := do
  if let some event ← change.pending.get then return event
  let fresh ← OneShot.new
  change.pending.modifyGet fun current =>
    let event := current.getD fresh
    (event, some event)

def notify (change : StateChange) : BaseIO Unit := do
  if let some event ← change.pending.swap none then discard <| event.resolve ()

def waitUntil (change : StateChange) (ready : IO Bool) (deadline : Option MonoInstantNs) :
    Async Bool := do
  repeat
    let event ← change.subscribe
    if ← ready then return true
    -- A continuous stream of changes cannot extend a finite budget.
    if let some limit := deadline then
      if limit.expiredAt (← MonoInstantNs.now) then return ← ready
    if (← selectUntil event.selector deadline).isNone then return ← ready

end StateChange

/-- Synchronous boundary for APIs that accept IO callbacks. `Async.block`
schedules even the synchronous prefix on a worker, changing the caller's
cancellation identity and potentially occupying the only worker. Start on
the calling thread and block once on the resulting task. -/
def blockOnCaller (action : Async α) : IO α := do
  (← Async.toIO action).block

/-- Construct the exact handle before publishing ownership. No throwing
spawn occurs in the handoff. Run the operation only once the gate has
been released outside the publishing mutex. A dropped gate passes none. -/
def gatedTask [Nonempty α] (run : Option α → Async β) :
    BaseIO (IO.Promise α × AsyncTask β) := do
  let gate ← IO.Promise.new
  let task ← BaseIO.bindTask gate.result? fun value => (run value).toBaseIO
  return (gate, task)

/-- Single-use selector for observing a shared task. The task runtime
cannot remove a chained callback, so it retains only an empty cell after
another selector wins. The task itself is never cancelled by this observer. -/
def taskSelector (task : Task α) : BaseIO (Selector α) := do
  let cell ← IO.mkRef (none : Option (Waiter α))
  return {
    tryFn := do
      if ← IO.hasFinished task then return some task.get
      return none
    registerFn waiter := do
      cell.set (some waiter)
      BaseIO.chainTask task (sync := true) fun value => do
        if let some pending ← cell.swap none then
          pending.race (pure ()) fun promise => promise.resolve (.ok value)
    unregisterFn := cell.set none
  }

/-- Adapt a transport token for selection. Publish through
`Http2.CancellationToken.cancel` so the signalling side also releases the
token lock before resolving waiters. -/
def safeTokenSelector (token : Std.CancellationToken) : Selector Unit where
  tryFn := do
    return if ← token.isCancelled then some () else none
  registerFn waiter := do
    let ready ← token.state.atomically do
      let state ← get
      if state.reason.isSome then return true
      unless ← waiter.checkFinished do
        set { state with consumers := state.consumers.enqueue (.select waiter) }
      return false
    if ready then
      discard <| (Std.CancellationToken.Consumer.select waiter).resolve
  unregisterFn := do
    token.state.atomically do
      let state ← get
      let consumers ← state.consumers.filterM fun
        | .normal _ => pure true
        | .select waiter => return !(← waiter.checkFinished)
      set { state with consumers }

end Grpc.Internal
