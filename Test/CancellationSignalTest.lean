import Grpc.Cancellation
import Grpc.Clock

open Grpc Std.Async

-- Keep the signal read-only and the two monotonic clocks distinct.
example (_signal : CancellationSignal) (_deadline : CloseDeadlineMs)
    (_instant : MonoInstantNs) (_duration : DurationNs) : True := by
  fail_if_success have _ := _signal.cancel
  fail_if_success have _ := _signal.event
  fail_if_success
    have _ : BaseIO Bool := CancellationSignal.rec (motive := fun _ => BaseIO Bool)
      (fun event => event.resolve .shutdown) _signal
  fail_if_success have _ : CloseDeadlineMs := _instant
  fail_if_success have _ : MonoInstantNs := (0 : Nat)
  fail_if_success have _ : MonoInstantNs := _deadline
  fail_if_success have _ : MonoInstantNs := _instant.add _instant
  fail_if_success have _ : Nat := _duration
  trivial

private def expect (ok : Bool) (message : String) : IO Unit := do
  unless ok do throw (IO.userError message)

private def expectWaiters (owner : Cancellation) (count : Nat) : IO Unit := do
  let actual ← Cancellation.TestSupport.registeredWaiters owner
  expect (actual == count) s!"expected {count} registrations, found {actual}"

private def testClocks : IO Unit := do
  let start : MonoInstantNs := ⟨1_234_567⟩
  let stop := start.add (.ofMilliseconds 2)
  expect (stop.nanos == 3_234_567 && !stop.expiredAt start && stop.expiredAt stop)
    "deadline computation or equality at the boundary"
  expect ((stop.remainingAt ⟨2_234_566⟩).ceilMilliseconds == 2 &&
          (stop.remainingAt ⟨3_234_566⟩).ceilMilliseconds == 1 &&
          (stop.remainingAt ⟨3_234_568⟩).ceilMilliseconds == 0)
    "timer conversion rounded down or underflowed"
  expect ((DurationNs.ofMilliseconds (2^80)).timerChunkMs == 2_147_483_647)
    "long timer overflowed"
  expect ((← (← CloseDeadlineMs.after 0).remainingMs) == 0) "zero close budget"
  let before ← MonoInstantNs.now
  expect (before.expiredAt (← MonoInstantNs.now)) "nonmonotonic clock"

private def testBroadcast : IO Unit := do
  let owner ← Cancellation.create
  expect (!(← owner.signal.isCancelled)) "fresh signal already cancelled"
  let waiters ← (Array.range 32).mapM fun _ => owner.signal.wait.toIO
  expectWaiters owner waiters.size
  expect (← owner.cancelWith .peerReset) "lost first cancellation"
  expect (!(← owner.cancelWith .shutdown)) "second publisher won"
  for waiter in waiters do
    expect ((← waiter.block) == .peerReset) "incorrect broadcast reason"
  expect ((← owner.signal.wait.block) == .peerReset) "late observer lost reason"
  expectWaiters owner 0

private def testRegistrationRace : IO Unit := do
  for late in [false, true] do
    let owner ← Cancellation.create
    let selector := owner.signal.selector
    let observed ← IO.Promise.new
    -- Force publication either between polling and registration or after
    -- registration. A synchronous consumer re-enters the same event's lock.
    let checked := { selector with
      tryFn := do
        let value ← selector.tryFn
        if late then discard <| owner.cancelWith .deadline
        return value
      registerFn := fun waiter => do
        BaseIO.chainTask (sync := true) waiter.promise.result? fun _ => do
          observed.resolve (← owner.signal.reason?)
        selector.registerFn waiter
    }
    let waiting ← Async.toIO <| Selectable.one #[.case checked pure]
    if !late then discard <| owner.cancelWith .deadline
    expect ((← waiting.block) == .deadline) "lost cancellation during registration"
    expect ((← IO.wait observed.result?) == some (some .deadline))
      "delivery did not expose the committed reason outside the mutex"
    expectWaiters owner 0

private def testConcurrentPublishers : IO Unit := do
  let reasons : Array Grpc.CancellationReason :=
    #[.deadline, .peerReset, .disconnected, .shutdown, .cancelled]
  for _ in [:32] do
    let owner ← Cancellation.create
    let observer ← owner.signal.wait.toIO
    let start ← IO.Promise.new
    let publishers ← reasons.mapM fun reason => Async.toIO do
      let () ← Async.ofAsyncTask (AsyncTask.ofPurePromise start)
      return if ← owner.cancelWith reason then some reason else none
    start.resolve ()
    let winners ← publishers.mapM fun task => task.block
    let reason ← observer.block
    expect (winners.filterMap id == #[reason] && (← owner.signal.reason?) == some reason)
      "sticky reason and elected publisher disagree"
    expectWaiters owner 0

private def testSiblingLinks : Async Unit := do
  let parent ← Cancellation.create
  let finish ← IO.Promise.new
  let siblings ← (Array.range 32).mapM fun i =>
    Async.toIO <| Cancellation.withLinked parent.signal fun child => do
      if i % 2 == 0 then
        let () ← Async.ofAsyncTask (AsyncTask.ofPurePromise finish)
        return none
      return some (← child.signal.wait)
  expectWaiters parent 32
  finish.resolve ()
  for i in [:siblings.size:2] do
    expect ((← Async.ofAsyncTask siblings[i]!) == none) "finished sibling was cancelled"
  expectWaiters parent 16
  discard <| parent.cancelWith .shutdown
  for i in [1:siblings.size:2] do
    expect ((← Async.ofAsyncTask siblings[i]!) == some .shutdown) "live sibling was unlinked"
  expectWaiters parent 0

private def testLinked : Async Unit := do
  let parent ← Cancellation.create
  let detached ← Cancellation.withLinked parent.signal fun child => do
    expectWaiters parent 1
    return child.signal
  expectWaiters parent 0
  for _ in [:256] do
    Cancellation.withLinked parent.signal fun child => do
      child.cancel
      expect ((← child.signal.wait) == .cancelled) "child cancellation missing"
    expectWaiters parent 0
    expect (!(← parent.isCancelled)) "child cancelled its parent"
  let threw ← try
      Cancellation.withLinked parent.signal fun _ => do
        expectWaiters parent 1
        throw (IO.userError "injected failure")
      pure false
    catch e => pure (toString e == "injected failure")
  expect threw "link swallowed the body error"
  expectWaiters parent 0
  Cancellation.withLinked parent.signal fun child => do
    Cancellation.withLinked child.signal fun grandchild => do
      let waiting ← grandchild.signal.wait.toIO
      discard <| parent.cancelWith .disconnected
      expect ((← Async.ofAsyncTask waiting) == .disconnected) "nested link lost reason"
    expectWaiters child 0
  expectWaiters parent 0
  expect (!(← detached.isCancelled)) "finished scope still linked"
  Cancellation.withLinked parent.signal fun child => do
    expect ((← child.signal.reason?) == some .disconnected) "late child started active"
  expectWaiters parent 0

def main : IO Unit := do
  let owner ← Cancellation.create
  let other ← Cancellation.create
  let signal := owner.signal
  expect (← signal.same owner.signal) "fresh views disagree on source identity"
  expect (!(← signal.same other.signal)) "distinct cancellation sources compare equal"
  owner.cancel
  other.cancel
  expect (← signal.same owner.signal) "cancellation changed source identity"
  expect (!(← signal.same other.signal)) "identity compared reasons instead of sources"
  testClocks
  testBroadcast
  testRegistrationRace
  testConcurrentPublishers
  testLinked.block
  testSiblingLinks.block
