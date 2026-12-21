module

public import Std.Sync.CancellationToken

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
