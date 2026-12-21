import Grpc.Internal.StreamPipe

open Grpc Std.Async
open Grpc.Internal (StreamPipe)

private def expect (ok : Bool) (message : String) : IO Unit := do
  unless ok do throw (IO.userError message)

private def checkResult [BEq α] [Repr α] (actual expected : Except StreamPipe.Error α) :
    IO Unit := do
  let ok := match actual, expected with
    | .ok a, .ok b => a == b
    | .error a, .error b => a == b
    | _, _ => false
  expect ok s!"expected {repr expected}, got {repr actual}"

private def newPipe (capacity : Option Nat := some 1) (signal : Option CancellationSignal := none) :
    IO (StreamPipe Nat) := do
  let .ok pipe ← StreamPipe.new capacity signal
    | throw (IO.userError "valid stream rejected")
  return pipe

private def expectWaiters (owner : Cancellation) (count : Nat) : IO Unit := do
  let actual ← Cancellation.TestSupport.registeredWaiters owner
  expect (actual == count) s!"expected {count} cancellation registrations, found {actual}"

private def testCapacity : Async Unit := do
  let .error .invalidCapacity ← StreamPipe.new (α := Nat) (some 0)
    | throw (IO.userError "zero-capacity pipe cannot make progress with trySend/tryRecv")
  let .ok pipe ← StreamPipe.new (α := Nat)
    | throw (IO.userError "invalid default capacity")
  for i in [:16] do checkResult (← pipe.trySend i) (.ok true)
  checkResult (← pipe.trySend 100) (.ok false)
  let waiting ← (pipe.send 16).toIO
  expect (!(← IO.hasFinished waiting)) "full pipe did not backpressure the writer"
  checkResult (← pipe.recv?) (.ok (some 0))
  checkResult (← Async.ofAsyncTask waiting) (.ok ())
  pipe.close
  pipe.close
  pipe.fail (Status.internal "late")
  for i in [1:17] do checkResult (← pipe.recv?) (.ok (some i))
  checkResult (← pipe.recv?) (.ok none)
  checkResult (← pipe.recv?) (.ok none)
  checkResult (← pipe.send 17) (.error .closed)
  let unbounded ← newPipe none
  for i in [:256] do checkResult (← unbounded.trySend i) (.ok true)
  unbounded.close
  for i in [:256] do checkResult (← unbounded.recv?) (.ok (some i))
  checkResult (← unbounded.recv?) (.ok none)

private def testCloseAndFailure : Async Unit := do
  let failure := Status.internal "deliberate terminal error"
  for fail in [false, true] do
    let owner ← Cancellation.create
    let pipe ← newPipe (signal := some owner.signal)
    checkResult (← pipe.send 0) (.ok ())
    let blocked ← (Array.range 8).mapM fun i => (pipe.send (i + 1)).toIO
    expectWaiters owner 8
    if fail then pipe.fail failure else pipe.close
    pipe.fail (Status.unknown "duplicate")
    pipe.close
    for writer in blocked do checkResult (← Async.ofAsyncTask writer) (.error .closed)
    expectWaiters owner 0
    checkResult (← pipe.recv?) (.ok (some 0))
    let terminal := if fail then Except.error (.failed failure) else Except.ok none
    checkResult (← pipe.recv?) terminal
    pipe.cancel
    checkResult (← pipe.recv?) terminal
    checkResult (← pipe.send 1) (.error .closed)
    let empty ← newPipe (signal := some owner.signal)
    let readers ← (Array.range 8).mapM fun _ => empty.recv?.toIO
    expectWaiters owner 8
    if fail then empty.fail failure else empty.close
    for reader in readers do checkResult (← Async.ofAsyncTask reader) terminal
    expectWaiters owner 0

private def testLocalCancel : Async Unit := do
  let owner ← Cancellation.create
  let pipe ← newPipe (signal := some owner.signal)
  checkResult (← pipe.send 1) (.ok ())
  let writer ← (pipe.send 2).toIO
  pipe.cancel
  pipe.cancel
  checkResult (← Async.ofAsyncTask writer) (.error .closed)
  checkResult (← pipe.recv?) (.ok none)
  let empty ← newPipe (signal := some owner.signal)
  let reader ← empty.recv?.toIO
  empty.cancel
  checkResult (← Async.ofAsyncTask reader) (.ok none)
  expectWaiters owner 0
  expect (!(← owner.isCancelled)) "local cancellation escaped the pipe"

private def testCallCancellation : Async Unit := do
  let owner ← Cancellation.create
  let empty ← newPipe (signal := some owner.signal)
  let full ← newPipe (signal := some owner.signal)
  checkResult (← full.send 1) (.ok ())
  let writer ← (full.send 2).toIO
  let reader ← empty.recv?.toIO
  expectWaiters owner 2
  discard <| owner.cancelWith .deadline
  let error := StreamPipe.Error.cancelled .deadline
  checkResult (← Async.ofAsyncTask writer) (.error error)
  checkResult (← Async.ofAsyncTask reader) (.error error)
  expectWaiters owner 0
  full.close
  full.cancel
  checkResult (← full.recv?) (.error error)
  checkResult (← empty.trySend 0) (.error error)
  let late ← newPipe (signal := some owner.signal)
  checkResult (← late.send 3) (.error error)
  checkResult (← late.recv?) (.error error)

private def testDeferredWake : Async Unit := do
  let owner ← Cancellation.create
  let pipe ← newPipe (signal := some owner.signal)
  let reader ← pipe.recv?.toIO
  expectWaiters owner 1
  let (sent, wake) ← pipe.trySendDeferred 42
  checkResult sent (.ok true)
  expect (!(← IO.hasFinished reader)) "deferred send resumed the reader under the outer lock"
  discard <| owner.cancelWith .peerReset
  wake
  checkResult (← Async.ofAsyncTask reader) (.error (.cancelled .peerReset))
  checkResult (← pipe.recv?) (.error (.cancelled .peerReset))
  expectWaiters owner 0

private def testRepeatedHandoff : Async Unit := do
  let owner ← Cancellation.create
  let pipe ← newPipe (signal := some owner.signal)
  for i in [:256] do
    let reader ← pipe.recv?.toIO
    expectWaiters owner 1
    checkResult (← pipe.send i) (.ok ())
    checkResult (← Async.ofAsyncTask reader) (.ok (some i))
    expectWaiters owner 0
    checkResult (← pipe.send i) (.ok ())
    let writer ← (pipe.send (i + 1)).toIO
    expectWaiters owner 1
    checkResult (← pipe.recv?) (.ok (some i))
    checkResult (← Async.ofAsyncTask writer) (.ok ())
    checkResult (← pipe.recv?) (.ok (some (i + 1)))
    expectWaiters owner 0
  pipe.close

/-- Multiple writers and readers compete for two slots. Check the multiset
of delivered items without assuming any ordering across different writers. -/
private def testManyProducers : Async Unit := do
  let owner ← Cancellation.create
  let pipe ← newPipe (some 2) (some owner.signal)
  let producers ← (Array.range 8).mapM fun i => Async.toIO do
    for j in [:128] do
      checkResult (← pipe.send (128 * i + j)) (.ok ())
  let consumers ← (Array.range 8).mapM fun _ => Async.toIO do
    let mut entries := #[]
    repeat
      let .ok entry ← pipe.recv? | throw (IO.userError "consumer failed unexpectedly")
      let some item := entry | break
      entries := entries.push item
    return entries
  for producer in producers do Async.ofAsyncTask producer
  pipe.close
  let mut results := #[]
  for consumer in consumers do results := results ++ (← Async.ofAsyncTask consumer)
  expect (results.qsort (· < ·) == Array.range (8 * 128)) "missing or duplicate delivery"
  expectWaiters owner 0

/-- Either the reader consumed the item or cancellation discarded it,
including when the send committed before the reader resumed. -/
private def testSimultaneous : Async Unit := do
  for _ in [:256] do
    let owner ← Cancellation.create
    let pipe ← newPipe (some 1) (some owner.signal)
    let reader ← pipe.recv?.toIO
    let start ← IO.Promise.new
    let send ← Async.toIO do
      let () ← Async.ofAsyncTask (AsyncTask.ofPurePromise start)
      pipe.send 100
    let cancel ← Async.toIO do
      let () ← Async.ofAsyncTask (AsyncTask.ofPurePromise start)
      owner.cancel
    start.resolve ()
    let msg ← Async.ofAsyncTask reader
    let sent ← Async.ofAsyncTask send
    Async.ofAsyncTask cancel
    match msg, sent with
    | .ok (some 100), .ok () | .error (.cancelled .cancelled), .ok ()
    | .error (.cancelled .cancelled), .error (.cancelled .cancelled) => pure ()
    | _, _ => throw (IO.userError s!"bad race {repr msg}, {repr sent}")
    checkResult (← pipe.recv?) (.error (.cancelled .cancelled))
    expectWaiters owner 0

def main : IO Unit := Async.block do
  testCapacity
  testCloseAndFailure
  testLocalCancel
  testCallCancellation
  testDeferredWake
  testRepeatedHandoff
  testManyProducers
  testSimultaneous
