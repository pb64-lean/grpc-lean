module

public import Grpc.Internal.Async

public section

/-!
Cancellation ownership is separate from observation. A call or supervisor
keeps the owner and can share its signal with any number of operations.
-/

namespace Grpc

open Std.Async

inductive CancellationReason where
  | deadline
  | peerReset
  | disconnected
  | shutdown
  | cancelled
  deriving Repr, DecidableEq

/-- Read-only view. The first reason remains observable after all waiters leave. -/
structure CancellationSignal where
  private mk ::
  -- Only store observations. A structure recursor can expose even a private
  -- field, so the writable event must stay on the owner.
  reason? : BaseIO (Option CancellationReason)
  selector : Selector CancellationReason
  private identity : IO.Ref Unit

namespace CancellationSignal

/-- Compare cancellation sources without acquiring the ability to signal them. -/
def same (left right : CancellationSignal) : BaseIO Bool :=
  left.identity.ptrEq right.identity

def isCancelled (signal : CancellationSignal) : BaseIO Bool := do
  return (← signal.reason?).isSome

def wait (signal : CancellationSignal) : Async CancellationReason :=
  Selectable.one #[.case signal.selector pure]

end CancellationSignal

/-- The sole capability for signalling cancellation. -/
structure Cancellation where
  private mk ::
  private event : Internal.OneShot CancellationReason
  private identity : IO.Ref Unit

namespace Cancellation

def create : IO Cancellation := do
  return .mk (← Internal.OneShot.new) (← IO.mkRef ())

def signal (owner : Cancellation) : CancellationSignal :=
  .mk owner.event.peek? owner.event.selector owner.identity

/-- Commit the first reason and deliver it outside the event's mutex. -/
def cancelWith (owner : Cancellation) (reason : CancellationReason) : BaseIO Bool :=
  owner.event.resolve reason

def cancel (owner : Cancellation) : BaseIO Unit :=
  discard <| owner.cancelWith .cancelled

def isCancelled (owner : Cancellation) : IO Bool := do
  return (← owner.event.peek?).isSome

/-- Capability identity without exposing or rendering the underlying signal. -/
def same (left right : Cancellation) : BaseIO Bool :=
  left.identity.ptrEq right.identity

/-- Serialize a trusted ownership transition against cancellation. The action
must not wait, run callbacks or re-enter this signal. -/
def linearizeIfActive (owner : Cancellation) (action : IO α) : IO (Option α) :=
  owner.event.linearizeIfPending action

/-- Synchronous join for existing IO owners. Async callers use `signal.wait`. -/
def wait (owner : Cancellation) : IO Unit := do
  discard <| (← owner.signal.wait.toIO).block

def selector (owner : Cancellation) : Selector CancellationReason :=
  owner.event.selector

/-- Scope a one-way parent-to-child link. Either cancellation ends the relay.
On ordinary or exceptional return disarm and join it so a long-lived parent
never retains registrations for completed calls. Do not let work depending
on the link outlive the body. -/
def withLinked (parent : CancellationSignal) (body : Cancellation → Async α) : Async α := do
  let child ← create
  if let some reason ← parent.reason? then
    discard <| child.cancelWith reason
    return ← body child
  let disarm ← Internal.OneShot.new (α := Unit)
  let relay ← Async.toIO do
    let reason? ← Selectable.one #[
      .case parent.selector fun reason => pure (some reason),
      .case child.selector fun _ => pure none,
      .case disarm.selector fun _ => pure none
    ]
    if let some reason := reason? then discard <| child.cancelWith reason
  try
    -- Parent cancellation can race relay registration. Start the body with
    -- any already committed parent reason, even if the relay has yet to run.
    if let some reason ← parent.reason? then discard <| child.cancelWith reason
    body child
  finally
    discard <| disarm.resolve ()
    Async.ofAsyncTask relay

namespace TestSupport

/-- Number of registered waiters, for bounded-retention tests. -/
def registeredWaiters (owner : Cancellation) : BaseIO Nat :=
  owner.event.registeredWaiters

end TestSupport

end Cancellation

end Grpc
