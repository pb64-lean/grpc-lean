module

public section

/-!
RPC instants and durations are measured in monotonic nanoseconds. Channel
close deadlines retain their separate monotonic millisecond clock. None of
these types coerce to one another or to natural numbers.
-/

namespace Grpc

structure DurationNs where
  nanos : Nat
  deriving Repr, DecidableEq

namespace DurationNs

def ofMilliseconds (ms : Nat) : DurationNs := ⟨ms * 1_000_000⟩

def ceilMilliseconds (duration : DurationNs) : Nat :=
  (duration.nanos + 999_999) / 1_000_000

/-- Arm one bounded native timer. Recheck the absolute deadline after each
wake, including when the remaining duration exceeds a timer chunk. -/
def timerChunkMs (duration : DurationNs) : Nat :=
  min duration.ceilMilliseconds 2_147_483_647

end DurationNs

structure MonoInstantNs where
  nanos : Nat
  deriving Repr, DecidableEq

namespace MonoInstantNs

def now : BaseIO MonoInstantNs := do return ⟨← IO.monoNanosNow⟩

def add (start : MonoInstantNs) (duration : DurationNs) : MonoInstantNs :=
  ⟨start.nanos + duration.nanos⟩

def expiredAt (deadline instant : MonoInstantNs) : Bool :=
  deadline.nanos ≤ instant.nanos

def remainingAt (deadline instant : MonoInstantNs) : DurationNs :=
  ⟨deadline.nanos - instant.nanos⟩

end MonoInstantNs

/-- Absolute `IO.monoMsNow` deadline for channel shutdown. -/
structure CloseDeadlineMs where
  millis : Nat
  deriving Repr, DecidableEq

namespace CloseDeadlineMs

def after (ms : Nat) : BaseIO CloseDeadlineMs := do
  return ⟨(← IO.monoMsNow) + ms⟩

def remainingMs (deadline : CloseDeadlineMs) : BaseIO Nat := do
  return deadline.millis - (← IO.monoMsNow)

end CloseDeadlineMs

end Grpc
