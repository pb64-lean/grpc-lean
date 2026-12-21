module

public import Grpc.ChannelLease
public import Grpc.Internal.Async
public import Std.Sync.Mutex

public section

/-!
# Effectful owner for a shared remote channel

The mutex stores the proof-bearing `Grpc.ChannelLease.State`; the resource is
never handed out without an exact lease.  Closing has one owner, publishes
draining before waiting, waits on a one-shot drain promise, invokes the
transport close hook exactly once, and publishes `closed` only after both that
hook and the pure finish transition succeed.

The implementation is generic so concurrency and failure paths can be tested
without a network.  The managed transport channel instantiates it with the
client connection and its close operation.  That close joins its exact reader
and writer tasks; the native socket API still relies on shutdown plus handle
finalization rather than exposing a synchronous descriptor-close proof.
-/

namespace Grpc.ChannelOwner

open Grpc.ChannelLease
open Std.Async

structure Hooks (Resource : Type) where
  close : Resource → Async Unit

inductive UseError where
  | unavailable (cause : AcquireError)
  | action (cause : IO.Error)
  /-- The exact call could not prove terminal cleanup and triggered close. -/
  | cleanupUncertain
  | supervisorInvariant

inductive OwnerCloseError where
  | transport (cause : IO.Error)
  | supervisorInvariant (cause : FinishCloseError)
  | completionDropped

private abbrev CloseDriver := AsyncTask (Except OwnerCloseError Unit)

private structure RuntimeState where
  model : State
  /-- Retain the exact task and its terminal result for all current and future joiners. -/
  driver : Option CloseDriver

structure Owner (Resource : Type) where
  private mk ::
  private resource : Resource
  private hooks : Hooks Resource
  private state : Std.Mutex RuntimeState
  private drained : IO.Promise Unit
  private driverReady : IO.Promise Unit

namespace Owner

def create (resource : Resource) (hooks : Hooks Resource) : IO (Owner Resource) := do
  let state ← Std.Mutex.new { model := State.initial, driver := none }
  let drained ← IO.Promise.new
  let driverReady ← IO.Promise.new
  pure (.mk resource hooks state drained driverReady)

def snapshot (owner : Owner Resource) : IO State :=
  owner.state.atomically do
    pure (← get).model

private def acquireLease (owner : Owner Resource) :
    BaseIO (Except AcquireError Lease) :=
  owner.state.atomically do
    let current ← get
    match acquire current.model with
    | .error error => pure (.error error)
    | .ok grant =>
        set { current with model := grant.state }
        pure (.ok grant.lease)

private def releaseLease (owner : Owner Resource) (lease : Lease) : BaseIO Bool := do
  let result : Except Unit Bool ← owner.state.atomically do
    let current ← get
    match release current.model lease with
    | .error _ => pure (.error ())
    | .ok next =>
        set { current with model := next }
        pure (.ok (next.phase == .draining && next.activeCount == 0))
  match result with
  | .error () => pure false
  | .ok becameDrained =>
      if becameDrained then owner.drained.resolve ()
      pure true

/--
Join the exact driver, including when the observer arrived before election.
`ofTask` gives each observer its own continuation, so cancelling an observer
cannot cancel the retained task. A failed hook leaves the model draining.
-/
private def awaitCompletion
    (owner : Owner Resource) : Async (Except OwnerCloseError Unit) := do
  let state := owner.state
  let some () ← Async.ofTask owner.driverReady.result?
    | return .error .completionDropped
  let some driver ← (state.atomically (do return (← get).driver) : BaseIO (Option CloseDriver))
    | return .error .completionDropped
  match ← Async.ofTask driver with
  | .ok result => return result
  | .error error => return .error (.transport error)

private def publishClosed (owner : Owner Resource) :
    BaseIO (Except OwnerCloseError Unit) :=
  owner.state.atomically do
    let current ← get
    match finishClose current.model with
    | .error error => pure (.error (.supervisorInvariant error))
    | .ok closed =>
        set { current with model := closed }
        pure (.ok ())

private def finishClaimedClose
    (owner : Owner Resource) : Async (Except OwnerCloseError Unit) := do
  let some () ← Async.ofTask owner.drained.result?
    | return .error .completionDropped
  owner.hooks.close owner.resource
  owner.publishClosed

/-- The sole claimant allocates an inert driver. This cannot throw between
election and publication, and no transport code can run under the mutex. -/
private def prepareCloseDriver
    (owner : Owner Resource) : BaseIO (IO.Promise Unit × CloseDriver) :=
  Grpc.Internal.gatedTask fun
    | some () => owner.finishClaimedClose
    | none => pure (.error .completionDropped)

private structure ClosePublication where
  start : Option (IO.Promise Unit)
  drained : Bool

/-- Install the draining model and exact close task together. A concurrent
poison can still be the last release even when another caller won election. -/
private def publishClose
    (owner : Owner Resource) (decision : BeginCloseDecision) (next : State) :
    Std.AtomicT RuntimeState BaseIO ClosePublication := do
  let drained := next.phase == .draining && next.activeCount == 0
  if decision == .claimed then
    let (start, driver) ← owner.prepareCloseDriver
    set ({ model := next, driver := some driver } : RuntimeState)
    return { start := some start, drained }
  modify fun current => { current with model := next }
  return { start := none, drained }

private def notifyClose (owner : Owner Resource) (publication : ClosePublication) :
    BaseIO Unit := do
  if publication.drained then owner.drained.resolve ()
  if let some start := publication.start then
    start.resolve ()
    owner.driverReady.resolve ()

/-- No suspension or throwing operation between election and wakeup. -/
private def requestCloseCore (owner : Owner Resource) : BaseIO BeginCloseDecision := do
  let (decision, publication) ← owner.state.atomically do
    let transition := beginClose (← get).model
    let publication ← owner.publishClose transition.decision transition.state
    return (transition.decision, publication)
  owner.notifyClose publication
  return decision

/-- Stop admission and publish the driver without waiting for leases or
transport cleanup. Safe inside a leased action. -/
def requestCloseAsync (owner : Owner Resource) : Async BeginCloseDecision := do
  owner.requestCloseCore

/-- Join a requested close. A caller holding a lease on this owner must
release it first. The elected transport hook must never join itself. -/
def awaitCloseAsync (owner : Owner Resource) : Async (Except OwnerCloseError Unit) :=
  owner.awaitCompletion

/-- Request and join close. All observers share the same terminal result,
including transport failure. Inside a lease or the close hook use only
`requestCloseAsync`, since joining there would wait for the caller itself. -/
def closeAsync (owner : Owner Resource) : Async (Except OwnerCloseError Unit) := do
  discard <| owner.requestCloseAsync
  owner.awaitCloseAsync

private def poisonAndReleaseLease
    (owner : Owner Resource) (lease : Lease) : BaseIO Bool := do
  let some publication ← owner.state.atomically do
      let transition := beginClose (← get).model
      let .ok next := release transition.state lease | return none
      return some (← owner.publishClose transition.decision next)
    | return false
  owner.notifyClose publication
  return true

/--
Result of a leased action that can explicitly report uncertain transport
cleanup.  That report atomically stops admission, releases the reporting
lease, and elects (or joins) the single connection closer before returning.
-/
inductive CheckedResult (α : Type) where
  | release (value : α)
  | cleanupUncertain

/--
Poison atomically on uncertain cleanup and leave the close driver in owner
custody. A managed caller can be nested inside another lease on this owner,
so it must defer joining that driver until all of the leases have drained.
-/
def withResourceCheckedDeferredAsync
    (owner : Owner Resource)
    (action : Resource → Async (CheckedResult α)) :
    Async (Except UseError α) := do
  let lease ← match ← owner.acquireLease with
    | .error error => return .error (.unavailable error)
    | .ok lease => pure lease
  let result : Except UseError α ← try
    match ← action owner.resource with
    | .release value => pure (.ok value)
    | .cleanupUncertain => pure (.error .cleanupUncertain)
  catch error =>
    pure (.error (.action error))
  let release := match result with
    | .error .cleanupUncertain => owner.poisonAndReleaseLease lease
    | _ => owner.releaseLease lease
  unless ← release do return .error .supervisorInvariant
  return result

/-- Hold one exact lease across suspension. Success and exception both
release it before returning to the caller. -/
def withResourceAsync
    (owner : Owner Resource) (action : Resource → Async α) :
    Async (Except UseError α) :=
  owner.withResourceCheckedDeferredAsync fun resource => do
    return .release (← action resource)

/-- Uncertain cleanup poisons the connection and joins close after release.
Use the deferred variant when the caller holds another lease on this owner. -/
def withResourceCheckedAsync
    (owner : Owner Resource)
    (action : Resource → Async (CheckedResult α)) :
    Async (Except UseError α) := do
  let result ← owner.withResourceCheckedDeferredAsync action
  if let .error .cleanupUncertain := result then
    discard <| owner.awaitCloseAsync
  return result

/-! Synchronous entry points. A request alone needs no task or wait. -/

def requestClose (owner : Owner Resource) : IO BeginCloseDecision :=
  owner.requestCloseCore

/-- Join only from outside this owner's leases and transport hook. -/
def awaitClose (owner : Owner Resource) : IO (Except OwnerCloseError Unit) :=
  Grpc.Internal.blockOnCaller owner.awaitCloseAsync

/-- Request and join close from outside this owner's leases and transport hook. -/
def close (owner : Owner Resource) : IO (Except OwnerCloseError Unit) :=
  Grpc.Internal.blockOnCaller owner.closeAsync

def withResource (owner : Owner Resource) (action : Resource → IO α) :
    IO (Except UseError α) :=
  Grpc.Internal.blockOnCaller <| owner.withResourceAsync fun resource => do action resource

def withResourceCheckedDeferred
    (owner : Owner Resource) (action : Resource → IO (CheckedResult α)) :
    IO (Except UseError α) :=
  Grpc.Internal.blockOnCaller <| owner.withResourceCheckedDeferredAsync fun resource => do action resource

def withResourceChecked
    (owner : Owner Resource) (action : Resource → IO (CheckedResult α)) :
    IO (Except UseError α) :=
  Grpc.Internal.blockOnCaller <| owner.withResourceCheckedAsync fun resource => do action resource

end Owner

end Grpc.ChannelOwner
