module

public import Grpc.Cancellation
public import Grpc.Clock
import Std.Tactic

public section

/-!
Per-call publication and retirement. The adapter applies `step` under the
connection mutex, together with the HTTP/2 transition and writer reservation.
Only after unlocking may it signal cancellation, run cleanup or emit frames.

A call can finish its own work normally. If an external event fences it, the
retiring owner needs an acknowledgement of the exact task's join. A deadline
reserves the right to respond, which a reset can still suppress until the
terminal frame has actually been reserved.
-/

namespace Grpc.CallLifecycle

structure Ticket where
  streamId : Nat
  generation : Nat
  deriving Repr, DecidableEq

/-- Position of the last reserved wire byte, including the gRPC prefix.
Queued bytes without HTTP/2 credit have no effect on this position. -/
inductive Output where
  | unopened
  | betweenMessages
  | inMessage
  deriving Repr, DecidableEq

inductive Outcome where
  | success
  | failure
  deriving Repr, DecidableEq

inductive Terminal where
  | result (outcome : Outcome)
  | deadlineExceeded
  | reset
  deriving Repr, DecidableEq

inductive Disposition where
  | terminalCommitted (terminal : Terminal)
  | suppressed
  deriving Repr, DecidableEq

/-- The call task can retire itself. An external winner takes custody
until it has joined that exact task and settled the wire disposition. -/
inductive Cleanup where
  | self
  | external
  deriving Repr, DecidableEq

/-- Only starting and active calls can admit application work. Expiry
fences that work immediately, while leaving the terminal decision pending. -/
inductive Phase where
  | starting
  | active (output : Output)
  | expiring (output : Output) (cleanup : Cleanup)
  | settled (disposition : Disposition) (reason : Option CancellationReason) (cleanup : Cleanup)
  | retired (disposition : Disposition) (reason : Option CancellationReason)
  deriving Repr, DecidableEq

def Phase.reason? : Phase → Option CancellationReason
  | .starting | .active _ => none
  | .expiring .. => some .deadline
  | .settled _ reason _ | .retired _ reason => reason

def Phase.sealed : Phase → Bool
  | .settled .. | .retired .. => true
  | _ => false

def Phase.retiring : Phase → Bool
  | .expiring _ .external | .settled _ _ .external => true
  | _ => false

def Phase.isRetired : Phase → Bool
  | .retired .. => true
  | _ => false

structure State where
  private mk ::
  ticket : Ticket
  deadline : Option MonoInstantNs
  phase : Phase
  deriving Repr, DecidableEq

def initial (ticket : Ticket) (deadline : Option MonoInstantNs := none) : State :=
  .mk ticket deadline .starting

def State.expiredAt (state : State) (now : MonoInstantNs) : Bool :=
  state.deadline.any (·.expiredAt now)

inductive Command where
  | activate
  | check
  | headers
  /-- One nonempty reservation. Mark the last fragment at a message boundary. -/
  | data (endsMessage : Bool)
  /-- Only presented at the head of the queue, after all preceding DATA. -/
  | finish (outcome : Outcome)
  | cancel (reason : CancellationReason)
  | emitDeadline
  /-- The call task finished its own cleanup. -/
  | returned
  /-- The external owner has joined the fenced task and completed cleanup. -/
  | joined
  deriving Repr, DecidableEq

structure Input where
  ticket : Ticket
  now : MonoInstantNs
  command : Command
  /-- Use `.external` for a reservation resumed by a connection reader,
  e.g. on WINDOW_UPDATE. The call task can handle its own expiry inline. -/
  onExpiry : Cleanup := .self
  deriving Repr, DecidableEq

inductive Action where
  | ignore
  | allow
  /-- Signal once. The new phase determines who owns cleanup. -/
  | fence (reason : CancellationReason)
  | publish (terminal : Terminal)
  | release
  deriving Repr, DecidableEq

structure Transition where
  state : State
  action : Action
  deriving Repr, DecidableEq

private def expire (output : Output) (cleanup : Cleanup) : Phase × Action :=
  (.expiring output cleanup, .fence .deadline)

private def externalCancel (phase : Phase) (output : Output) (expired : Bool)
    (reason : CancellationReason) : Phase × Action :=
  if reason = .deadline then
    if expired then expire output .external else (phase, .ignore)
  else
    (.settled .suppressed (some reason) .external, .fence reason)

private def publish (terminal : Terminal) (reason : Option CancellationReason)
    (cleanup : Cleanup) : Phase × Action :=
  (.settled (.terminalCommitted terminal) reason cleanup, .publish terminal)

private def activeStep (output : Output) (expired : Bool) (command : Command)
    (onExpiry : Cleanup) : Phase × Action :=
  let unchanged : Phase × Action := (.active output, .ignore)
  match command with
  | .cancel reason => externalCancel (.active output) output expired reason
  | .activate | .emitDeadline | .returned | .joined => unchanged
  | _ =>
    if expired then expire output onExpiry
    else match command with
      | .check => (.active output, .allow)
      | .headers =>
        if output = .unopened then (.active .betweenMessages, .allow) else unchanged
      | .data endsMessage =>
        if output = .unopened then unchanged
        else (.active (if endsMessage then .betweenMessages else .inMessage), .allow)
      | .finish outcome =>
        if output = .inMessage then unchanged else publish (.result outcome) none .self
      | _ => unchanged

private def advance (phase : Phase) (expired : Bool) (command : Command)
    (onExpiry : Cleanup) : Phase × Action :=
  match phase with
  | .starting =>
    match command with
    | .activate =>
      if expired then expire .unopened onExpiry else (.active .unopened, .allow)
    | .cancel reason => externalCancel phase .unopened expired reason
    | _ => (phase, .ignore)
  | .active output => activeStep output expired command onExpiry
  | .expiring output cleanup =>
    match command with
    | .emitDeadline =>
      -- A partially reserved message cannot be followed by trailers.
      let terminal := if output = .inMessage then Terminal.reset else .deadlineExceeded
      publish terminal (some .deadline) cleanup
    | .cancel reason =>
      if reason = .deadline then (phase, .ignore)
      else (.settled .suppressed (some .deadline) cleanup, .ignore)
    | _ => (phase, .ignore)
  | .settled disposition reason cleanup =>
    match cleanup, command with
    | .self, .returned | .external, .joined => (.retired disposition reason, .release)
    | _, _ => (phase, .ignore)
  | .retired .. => (phase, .ignore)

/-- Always install the returned state, even when no action is needed.
In particular a peer reset can silently revoke pending deadline output. -/
def step (state : State) (input : Input) : Transition :=
  if input.ticket = state.ticket then
    let (phase, action) :=
      advance state.phase (state.expiredAt input.now) input.command input.onExpiry
    ⟨{ state with phase }, action⟩
  else ⟨state, .ignore⟩

/-- A trace of reservations, including any reset replacing deadline trailers. -/
def publications (state : State) : List Input → List Terminal
  | [] => []
  | input :: rest =>
    let next := step state input
    let tail := publications next.state rest
    match next.action with
    | .publish terminal => terminal :: tail
    | _ => tail

def finalState (state : State) : List Input → State
  | [] => state
  | input :: rest => finalState (step state input).state rest

theorem stale_ticket_noop (state : State) (input : Input)
    (stale : input.ticket ≠ state.ticket) :
    step state input = ⟨state, .ignore⟩ := by
  simp [step, stale]

private theorem advance_reason (phase : Phase) (expired : Bool) (command : Command)
    (onExpiry : Cleanup) (reason : CancellationReason) (present : phase.reason? = some reason) :
    (advance phase expired command onExpiry).1.reason? = some reason := by
  cases phase with
  | starting | active => simp [Phase.reason?] at present
  | expiring output cleanup =>
    simp [Phase.reason?] at present
    subst reason
    cases command <;> simp [advance, publish] <;> first | rfl | split <;> rfl
  | settled disposition cause cleanup =>
    cases cleanup <;> cases command <;> simpa [advance, Phase.reason?] using present
  | retired => exact present

/-- Suppressing pending output cannot overwrite the first cancellation. -/
theorem first_reason_sticky (state : State) (reason : CancellationReason)
    (present : state.phase.reason? = some reason) (inputs : List Input) :
    (finalState state inputs).phase.reason? = some reason := by
  induction inputs generalizing state with
  | nil => exact present
  | cons input rest ih =>
    apply ih (step state input).state
    unfold step
    split
    · exact advance_reason _ _ _ _ _ present
    · exact present

private theorem advance_sealed (phase : Phase) (expired : Bool) (command : Command)
    (onExpiry : Cleanup) (closed : phase.sealed = true) :
    (advance phase expired command onExpiry).1.sealed = true ∧
    ∀ terminal, (advance phase expired command onExpiry).2 ≠ .publish terminal := by
  cases phase with
  | settled disposition cause cleanup => cases cleanup <;> cases command <;> simp [advance, Phase.sealed]
  | _ => simp_all [advance, Phase.sealed]

private theorem advance_published (phase : Phase) (expired : Bool) (command : Command)
    (onExpiry : Cleanup) (terminal : Terminal)
    (emitted : (advance phase expired command onExpiry).2 = .publish terminal) :
    (advance phase expired command onExpiry).1.sealed = true := by
  cases phase with
  | starting =>
    cases command <;> simp [advance, externalCancel, expire] at emitted <;>
      (repeat' split at emitted) <;> contradiction
  | active output =>
    cases command <;> simp [advance, activeStep, externalCancel, expire, publish] at emitted ⊢
    all_goals (repeat' split at emitted) <;> simp_all [Phase.sealed]
  | expiring output cleanup =>
    cases command <;> simp [advance, publish, Phase.sealed] at emitted ⊢
    split at emitted <;> contradiction
  | settled disposition cause cleanup =>
    cases cleanup <;> cases command <;> simp [advance] at emitted
  | retired => rfl

private theorem sealed_no_publications (state : State) (closed : state.phase.sealed = true)
    (inputs : List Input) : publications state inputs = [] := by
  induction inputs generalizing state with
  | nil => rfl
  | cons input rest ih =>
    have stable : (step state input).state.phase.sealed = true ∧
        ∀ terminal, (step state input).action ≠ .publish terminal := by
      unfold step
      split
      · exact advance_sealed _ _ _ _ closed
      · simp [closed]
    simp only [publications, ih _ stable.1]
    split
    · exact False.elim (stable.2 _ ‹_›)
    · rfl

/-- Includes all attempts to finish the call, even stale or repeated ones. -/
theorem terminal_publication_at_most_once (state : State) (inputs : List Input) :
    (publications state inputs).length ≤ 1 := by
  induction inputs generalizing state with
  | nil => exact Nat.zero_le _
  | cons input rest ih =>
    simp only [publications]
    split
    · rename_i terminal emitted
      have closed : (step state input).state.phase.sealed = true := by
        unfold step at emitted ⊢
        split at emitted
        · rename_i same
          rw [ite_eq_left same]
          exact advance_published _ _ _ _ _ emitted
        · contradiction
      simp [sealed_no_publications _ closed]
    · exact ih _

theorem reset_suppresses_publication (state : State) (now : MonoInstantNs)
    (inputs : List Input) :
    publications state (⟨state.ticket, now, .cancel .peerReset, .external⟩ :: inputs) = [] := by
  let input : Input := ⟨state.ticket, now, .cancel .peerReset, .external⟩
  have fenced : (step state input).state.phase.sealed = true ∧
      ∀ terminal, (step state input).action ≠ .publish terminal := by
    simp only [step, input]
    cases state.phase with
    | settled disposition cause cleanup => cases cleanup <;> simp [advance, Phase.sealed]
    | _ => simp [advance, activeStep, externalCancel, Phase.sealed]
  change publications state (input :: inputs) = []
  simp only [publications, sealed_no_publications _ fenced.1]
  split
  · exact False.elim (fenced.2 _ ‹_›)
  · rfl

private theorem advance_deadline (phase : Phase) (expired : Bool) (command : Command)
    (onExpiry : Cleanup) (due : expired = true ∨ phase.reason? = some .deadline) :
    (advance phase expired command onExpiry).2 ≠ .publish (.result .success) := by
  cases phase with
  | starting =>
    cases command <;> simp [advance, externalCancel, expire] <;> (repeat' split) <;> simp
  | active output =>
    simp [Phase.reason?] at due
    cases command <;> simp [advance, activeStep, externalCancel, due, expire]
    split <;> simp
  | expiring output cleanup =>
    cases command <;> simp [advance, publish] <;> split <;> simp
  | settled disposition cause cleanup =>
    cases cleanup <;> cases command <;> simp [advance]
  | retired => simp [advance]

/-- Covers both a late clock observation and an already fenced call. -/
theorem deadline_precludes_success (state : State) (input : Input)
    (due : state.expiredAt input.now = true ∨ state.phase.reason? = some .deadline) :
    (step state input).action ≠ .publish (.result .success) := by
  unfold step
  split
  · exact advance_deadline _ _ _ _ due
  · simp

private theorem retiring_step (state : State) (input : Input)
    (owned : state.phase.retiring = true) :
    (step state input).state.ticket = state.ticket ∧
      ((step state input).state.phase.retiring = true ∨
        (input.ticket = state.ticket ∧ input.command = .joined ∧
          state.phase.sealed = true ∧ (step state input).action = .release)) := by
  unfold step
  split
  · rename_i same
    cases hp : state.phase with
    | expiring output cleanup =>
      cases cleanup <;> simp [hp, Phase.retiring] at owned
      cases input.command <;> simp [advance, publish]
      all_goals first | rfl | split <;> rfl
    | settled disposition cause cleanup =>
      cases cleanup <;> simp [hp, Phase.retiring] at owned
      cases input.command <;> simp [advance, same, Phase.retiring, Phase.sealed]
    | _ => simp [hp, Phase.retiring] at owned
  · simp [owned]

/-- Once responsibility transfers, the trace must contain an exact-ticket
join after output is settled. A normal return from the call task cannot
release the retiring owner's entry. -/
theorem retire_requires_join (state : State) (inputs : List Input)
    (owned : state.phase.retiring = true)
    (released : (finalState state inputs).phase.isRetired = true) :
    ∃ before input after, inputs = before ++ input :: after ∧
      input.ticket = state.ticket ∧ input.command = .joined ∧
      (finalState state before).phase.sealed = true ∧
      (step (finalState state before) input).action = .release := by
  induction inputs generalizing state with
  | nil =>
    cases hp : state.phase <;> simp [finalState, hp, Phase.retiring, Phase.isRetired] at owned released
  | cons input rest ih =>
    obtain ⟨ticket, pending | joined⟩ := retiring_step state input owned
    · obtain ⟨before, ack, after, eq, exactTicket, join, closed, release⟩ :=
        ih (step state input).state pending released
      exact ⟨input :: before, ack, after, by simp [eq], exactTicket.trans ticket,
        join, closed, release⟩
    · exact ⟨[], input, rest, rfl, joined⟩

end Grpc.CallLifecycle
