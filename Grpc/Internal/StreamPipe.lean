module

public import Grpc.Cancellation
public import Grpc.Status
import Std.Sync.Channel

public section

/-!
A cooperatively backpressured message pipe. Lean 4.35's bounded channel
does not wake blocked senders on close. Use the channel only for storage,
with no registered channel consumers or producers. All waiting happens on
a removable readiness event and, optionally, the call's cancellation signal.
-/

namespace Grpc.Internal

open Std.Async

namespace StreamPipe

inductive Error where
  | invalidCapacity
  | closed
  | failed (status : Status)
  | cancelled (reason : CancellationReason)
  deriving Repr, DecidableEq

private inductive State (α : Type) where
  | live (buffer : Std.CloseableChannel α) (ready : Option (OneShot Unit))
  | draining (buffer : Std.CloseableChannel α) (failure : Option Status)
  | done (error : Option Error)

end StreamPipe

structure StreamPipe (α : Type) where
  private mk ::
  private state : Std.Mutex (StreamPipe.State α)
  private cancellation : Option CancellationSignal

namespace StreamPipe

/-- Zero capacity would need a rendezvous. An explicit `none` selects
unbounded storage for streams with a separate flow-control budget. -/
def new (capacity : Option Nat := some 16) (cancellation : Option CancellationSignal := none) :
    BaseIO (Except Error (StreamPipe α)) := do
  if capacity == some 0 then return .error .invalidCapacity
  let buffer ← Std.CloseableChannel.new (α := α) capacity
  return .ok (.mk (← Std.Mutex.new (.live buffer none)) cancellation)

private inductive Attempt (β : Type) where
  | ready (result : Except Error β)
  | wait (event : OneShot Unit)

/-- Full and empty are mutually exclusive. One event per blocked interval
suffices for either direction. Reuse it until the next change, so no wakeup
can be lost between an unsuccessful probe and selector registration. -/
private def park (buffer : Std.CloseableChannel α) (ready : Option (OneShot Unit)) :
    BaseIO (State α × Attempt β) := do
  let event ← match ready with
    | some event => pure event
    | none => OneShot.new
  return (.live buffer (some event), .wait event)

/-- There is no permanent registration on a call. A blocked operation races
the signal, and every operation checks its sticky value before accessing data. -/
private def State.observe (state : State α) (signal : Option CancellationSignal) :
    BaseIO (State α) := do
  if let .done _ := state then return state
  if let some signal := signal then
    if let some reason ← signal.reason? then
      return .done (some (.cancelled reason))
  return state

/-- No callbacks under the pipe mutex. Retain discarded storage until after
unlocking as even dropping the last reference to an item can wake user code. -/
private def notify (before after : State α) : BaseIO Unit := do
  match before, after with
  | .live _ (some _), .live _ (some _) => pure ()
  | .live _ (some event), _ => discard <| event.resolve ()
  | _, _ => pure ()
  match before, after with
  | .live buffer _, .done _ | .draining buffer _, .done _ =>
    discard <| buffer.close.toBaseIO
  | _, _ => pure ()

private def transact (pipe : StreamPipe α) (op : State α → BaseIO (State α × β)) :
    BaseIO (β × BaseIO Unit) :=
  pipe.state.atomically do
    let before ← get
    let (after, result) ← op (← before.observe pipe.cancellation)
    set after
    return (result, notify before after)

private def sendStep (item : α) (state : State α) : BaseIO (State α × Attempt Unit) := do
  match state with
  | .live buffer ready =>
    if ← buffer.trySend item then
      return (.live buffer none, .ready (.ok ()))
    park buffer ready
  | .done (some (.cancelled reason)) => return (state, .ready (.error (.cancelled reason)))
  | .draining .. | .done .. => return (state, .ready (.error .closed))

private def recvStep (state : State α) : BaseIO (State α × Attempt (Option α)) := do
  match state with
  | .live buffer ready =>
    if let some item ← buffer.tryRecv then
      return (.live buffer none, .ready (.ok (some item)))
    park buffer ready
  | .draining buffer failure =>
    if let some item ← buffer.tryRecv then
      return (state, .ready (.ok (some item)))
    let error := failure.map Error.failed
    return (.done error, .ready (error.elim (.ok none) Except.error))
  | .done error =>
    return (state, .ready (error.elim (.ok none) Except.error))

/-- Selection consumes no data. Recheck cancellation and the channel
together on each retry, including when both selectors were ready. -/
private def retry (pipe : StreamPipe α) (op : State α → BaseIO (State α × Attempt β)) :
    Async (Except Error β) := do
  repeat
    let (attempt, wake) ← pipe.transact op
    wake
    match attempt with
    | .ready result => return result
    | .wait event =>
      match pipe.cancellation with
      | none => event.wait
      | some signal =>
        Selectable.one #[
          .case event.selector fun _ => pure (),
          .case signal.selector fun _ => pure ()
        ]

def send (pipe : StreamPipe α) (item : α) : Async (Except Error Unit) :=
  pipe.retry (sendStep item)

def recv? (pipe : StreamPipe α) : Async (Except Error (Option α)) :=
  pipe.retry recvStep

/-- Nonblocking admission for a caller holding an outer lock. It must run
the returned notification after unlocking, including on failure. -/
def trySendDeferred (pipe : StreamPipe α) (item : α) : BaseIO (Except Error Bool × BaseIO Unit) := do
  let (attempt, wake) ← pipe.transact (sendStep item)
  match attempt with
  | .ready result => return (result.map fun _ => true, wake)
  | .wait _ => return (.ok false, wake)

def trySend (pipe : StreamPipe α) (item : α) : BaseIO (Except Error Bool) := do
  let (result, wake) ← pipe.trySendDeferred item
  wake
  return result

private def beginDrain (pipe : StreamPipe α) (failure : Option Status) : BaseIO Unit := do
  let (_, wake) ← pipe.transact fun state => do
    match state with
    | .live buffer _ => return (.draining buffer failure, ())
    | _ => return (state, ())
  wake

/-- Stop sends immediately. The receiver drains accepted items before EOF. -/
def close (pipe : StreamPipe α) : BaseIO Unit :=
  pipe.beginDrain none

/-- Terminal errors occupy no channel space and remain observable after drain. -/
def fail (pipe : StreamPipe α) (status : Status) : BaseIO Unit :=
  pipe.beginDrain (some status)

/-- A local consumer abandoning a stream discards unread items and sees EOF.
An already observed terminal result, including call cancellation, is sticky. -/
def cancel (pipe : StreamPipe α) : BaseIO Unit := do
  let (_, wake) ← pipe.transact fun state => do
    match state with
    | .done _ => return (state, ())
    | _ => return (.done none, ())
  wake

end StreamPipe

end Grpc.Internal
