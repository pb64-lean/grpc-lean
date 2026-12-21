import Grpc.Cancellation
import Grpc.Clock
import Grpc.Protocol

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

private def request (owner : Cancellation) (deadline : Option MonoInstantNs := none) :
    RequestContext :=
  { method := ⟨"test.Wait", "Call"⟩, metadata := {}, deadline, cancellation := owner.signal }

private def expectError (result : Except Status α) (code : Code) : IO Unit := do
  let .error status := result | throw (IO.userError "expected a cancellation status")
  expect (status.code == code) s!"expected {repr code}, got {repr status.code}"

/-- Keep the source promise alive, then use the dropped result of a second
promise as a lifetime witness for a captured continuation. -/
private def observeWithWitness (ctx : RequestContext) (unresolved : IO.Promise Nat)
    (cancelled : IO.Ref Nat) : IO (Task (Option Unit) × AsyncTask (Except Status Nat)) := do
  let witness ← IO.Promise.new
  let action : GrpcM Nat := do
    let result ← ctx.awaitPromise unresolved (do
      discard <| witness.isResolved
      cancelled.modify (· + 1))
    witness.resolve ()
    return result
  return (witness.result?, ← action.runCatching.toIO)

/-- This witness is held directly by the losing selector continuation, so
retaining a Waiter in a task callback fails this test even if the outer
application continuation was released. -/
private def observeSelector (ctx : RequestContext) (unresolved : IO.Promise Nat) :
    IO (Task (Option Unit) × AsyncTask Unit) := do
  let witness ← IO.Promise.new
  let selector ← Grpc.Internal.taskSelector unresolved.result?
  let wait ← Async.toIO <| Selectable.one #[
    .case selector fun _ => do
      discard <| ctx.cancellation.isCancelled
      witness.resolve (),
    .case ctx.cancellation.selector fun _ => pure () ]
  return (witness.result?, wait)

private def expectReleased (witness : Task (Option Unit)) : IO Unit := do
  for _ in [:2000] do
    if ← IO.hasFinished witness then
      expect witness.get.isNone "losing continuation unexpectedly ran"
      return
    IO.sleep 1
  throw (IO.userError "unresolved promise retained a cancelled continuation")

private def testDetachment : IO Unit := do
  let pending ← IO.Promise.new
  let cancelled ← IO.mkRef 0
  for i in [:32] do
    let owner ← Cancellation.create
    let ctx := request owner
    let (appWitness, app) ← observeWithWitness ctx pending cancelled
    let (selectorWitness, select) ← observeSelector ctx pending
    expectWaiters owner 2
    expect (!(← IO.hasFinished selectorWitness)) "selector witness was never retained"
    discard <| owner.cancelWith .peerReset
    owner.cancel
    expectError (← app.block) .cancelled
    select.block
    expect ((← cancelled.get) == i + 1) "onCancel ran more or less than once"
    expectWaiters owner 0
    expectReleased selectorWitness
    expectReleased appWitness
  expect (!(← pending.isResolved)) "cancellation resolved a shared promise"
  pending.resolve 99
  expect ((← cancelled.get) == 32) "late resolution invoked onCancel again"

private def testRequestContext : IO Unit := do
  let owner ← Cancellation.create
  let ctx := request owner
  let calls ← IO.mkRef 0
  let increment := calls.modify (· + 1)
  let ready ← IO.Promise.new
  ready.resolve 42
  let .ok 42 ← (ctx.awaitPromise ready increment).runBlocking
    | throw (IO.userError "ready promise did not deliver")
  expect ((← calls.get) == 0) "ready promise invoked onCancel"
  let expired := request owner (some ⟨0⟩)
  expectError (← (expired.awaitPromise ready increment).runBlocking) .deadlineExceeded
  expectError (← (expired.sleep 0).runBlocking) .deadlineExceeded
  let .ok .exceeded ← expired.remainingDeadline.runBlocking
    | throw (IO.userError "expired deadline still had a budget")
  expect ((← calls.get) == 1) "expired promise did not clean up exactly once"
  let gate ← IO.Promise.new
  let task ← Async.toIO do
    discard <| Async.ofTask gate.result?
    return 7
  let waiting ← (ctx.awaitTask task).runCatching.toIO
  let sleeper ← (ctx.sleep 30000).runCatching.toIO
  let cancelled ← ctx.waitCancelled.runCatching.toIO
  expectWaiters owner 3
  discard <| owner.cancelWith .shutdown
  expectError (← waiting.block) .cancelled
  expectError (← sleeper.block) .cancelled
  let .ok .shutdown ← cancelled.block | throw (IO.userError "waitCancelled lost shutdown")
  expectError (← (ctx.awaitPromise ready increment).runBlocking) .cancelled
  expect ((← calls.get) == 2) "pre-cancelled wait did not invoke onCancel once"
  expectWaiters owner 0
  expect (!(← IO.hasFinished task)) "awaitTask cancelled a shared task"
  gate.resolve ()
  expect ((← task.block) == 7) "shared task lost its result"
  let owner ← Cancellation.create
  let failure ← Async.toIO (do
    Std.Async.sleep 1
    throw (IO.userError "post-suspension IO failure") : Async Unit)
  let .error status ← ((request owner).awaitTask failure).runBlocking
    | throw (IO.userError "IO failure escaped awaitTask")
  expect (status.messageD.contains "post-suspension") "IO error context was lost"
  expectWaiters owner 0

private def testDroppedPromise (cancellable : Bool) : IO Unit := do
  let owner ← Cancellation.create
  let observe : IO (AsyncTask (Except Status Nat)) := do
    let promise ← IO.Promise.new
    let action := if cancellable then (request owner).awaitPromise promise
      else GrpcM.awaitPromise promise
    action.runCatching.toIO
  let task ← observe
  for _ in [:2000] do
    if ← IO.hasFinished task then break
    IO.sleep 1
  unless ← IO.hasFinished task do
    owner.cancel
    throw (IO.userError "promise observer kept a dropped promise alive")
  expectError (← task.block) .internal
  expectWaiters owner 0

/-- Errors after a real suspension must cross exactly the same typed
boundary as immediate failures. -/
private def testAsyncResults : IO Unit := do
  let ready ← IO.Promise.new (α := Nat)
  ready.resolve 7
  let .ok 7 ← (GrpcM.awaitPromise ready).runBlocking
    | throw (IO.userError "ready plain promise lost its value")
  let release ← IO.Promise.new (α := Unit)
  let interrupted : Async Nat := do
    discard <| Async.ofTask release.result?
    throw (IO.userError "delayed failure")
  let rejected : GrpcM Nat := GrpcM.ofAsyncExcept do
    discard <| Async.ofTask release.result?
    return .error (Status.error .permissionDenied "denied")
  let caught ← (GrpcM.ofAsync interrupted).runCatching.toIO
  let uncaught : GrpcM Nat := ExceptT.mk (Except.ok <$> interrupted)
  let lifted ← (GrpcM.runCatching uncaught).toIO
  let typed ← rejected.runCatching.toIO
  release.resolve ()
  for task in [caught, lifted] do
    let .error status ← task.block | throw (IO.userError "async IO failure was swallowed")
    expect (status.messageD == "delayed failure") "typed IO failure lost its message"
  expectError (← typed.block) .permissionDenied

def main : IO Unit := do
  testAsyncResults
  testDetachment
  testRequestContext
  testDroppedPromise false
  testDroppedPromise true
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
