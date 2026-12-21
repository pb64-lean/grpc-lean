import Grpc.CallLifecycle

open Grpc Grpc.CallLifecycle

private def ticket : Ticket := ⟨7, 3⟩
private def fresh : State := initial ticket (some ⟨10⟩)

private def event (command : Command) (now : Nat := 5)
    (onExpiry : Cleanup := .self) : Input :=
  ⟨ticket, ⟨now⟩, command, onExpiry⟩

private def expect (ok : Bool) (message : String) : IO Unit := do
  unless ok do throw (IO.userError message)

private def drive (state : State) (command : Command) (expected : Action)
    (now : Nat := 5) (onExpiry : Cleanup := .self) : IO State := do
  let result := step state (event command now onExpiry)
  expect (result.action == expected)
    s!"{repr state.phase} + {repr command} yielded {repr result.action}, expected {repr expected}"
  return result.state

private def testCommitted : IO Unit := do
  let started ← drive fresh .activate .allow
  let active ← drive started .check .allow
  let headers ← drive active .headers .allow
  let message ← drive headers (.data false) .allow
  let held ← drive message (.finish .success) .ignore
  expect (held == message) "trailing status split a message"
  let boundary ← drive held (.data true) .allow
  let done ← drive boundary (.finish .success) (.publish (.result .success)) 9
  for cmd in [Command.cancel .deadline, .emitDeadline, .cancel .peerReset,
      .data true, .finish .failure, .joined] do
    let unchanged ← drive done cmd .ignore 10
    expect (done == unchanged) "committed success was revoked"
  let retired ← drive done .returned .release 11
  expect retired.phase.isRetired "successful task failed to retire"
  let failed ← drive boundary (.finish .failure) (.publish (.result .failure)) 9
  let late := [event (.cancel .deadline) 10, event .emitDeadline 10,
    event (.data true) 11, event (.finish .success) 12]
  expect ((publications failed late).isEmpty && finalState failed late == failed)
    "expiry or late credit published after committed failure trailers"
  let untimed := initial ticket
  let inputs := [event .activate, event (.cancel .deadline) 100,
    event (.finish .failure) 101, event (.finish .success) 102]
  expect (publications untimed inputs == [.result .failure]) "untimed failure publication"

private def testExternalCancellation : IO Unit := do
  let running ← drive fresh .activate .allow
  for state in [fresh, running] do
    for reason in [CancellationReason.peerReset, .shutdown, .disconnected, .cancelled] do
      let fenced ← drive state (.cancel reason) (.fence reason)
      expect (fenced.phase == .settled .suppressed (some reason) .external)
        "external cancellation did not transfer ownership"
      for cmd in [Command.activate, .headers, .data true, .returned, .cancel .deadline,
          .cancel .shutdown, .emitDeadline, .finish .success] do
        let unchanged ← drive fenced cmd .ignore 10
        expect (unchanged == fenced) "late work changed a fenced call"
      let retired ← drive fenced .joined .release 11
      expect (retired.phase == .retired .suppressed (some reason)) "join changed first reason"
      discard <| drive retired .joined .ignore 12

private def testDeadline : IO Unit := do
  let active ← drive fresh .activate .allow
  let early ← drive active (.cancel .deadline) .ignore 9
  expect (early == active) "early timer fenced an active call"
  let headers ← drive active .headers .allow
  let partialMessage ← drive headers (.data false) .allow
  let boundary ← drive partialMessage (.data true) .allow
  for state in [fresh, active, headers, boundary, partialMessage] do
    let expected := if state == partialMessage then Terminal.reset else .deadlineExceeded
    let due ← drive state (.cancel .deadline) (.fence .deadline) 10
    expect due.phase.retiring "scheduler did not claim cleanup"
    discard <| drive due .joined .ignore 10
    let sent ← drive due .emitDeadline (.publish expected) 11
    discard <| drive sent .emitDeadline .ignore 12
    discard <| drive sent .returned .ignore 12
    discard <| drive sent .joined .release 13
    let reset ← drive due (.cancel .peerReset) .ignore 11
    expect (reset.phase == .settled .suppressed (some .deadline) .external)
      "reset did not suppress pending deadline output while preserving the first reason"
    discard <| drive reset .emitDeadline .ignore 12
    discard <| drive reset .joined .release 13
  -- A self-observed expiry needs no retiring task. A reader resuming the
  -- same reservation on WINDOW_UPDATE must hand off cleanup instead.
  for command in [Command.check, .headers, .finish .success, .finish .failure] do
    let due ← drive active command (.fence .deadline) 10
    expect (!due.phase.retiring) "self-expiry transferred cleanup"
    let sent ← drive due .emitDeadline (.publish .deadlineExceeded) 11
    discard <| drive sent .returned .release 12
  let resumed ← drive partialMessage (.data true) (.fence .deadline) 10 .external
  expect resumed.phase.retiring "reader inherited the call task's cleanup"
  discard <| drive resumed .emitDeadline (.publish .reset) 11
  let expired ← drive fresh .activate (.fence .deadline) 10
  discard <| drive expired .check .ignore 11

private def testTickets : IO Unit := do
  let active ← drive fresh .activate .allow
  let fenced ← drive active (.cancel .peerReset) (.fence .peerReset)
  for stale in [Ticket.mk 7 2, Ticket.mk 5 3] do
    for state in [fresh, active, fenced] do
      for command in [Command.activate, .cancel .shutdown, .finish .success, .joined] do
        let result := step state { event command with ticket := stale }
        expect (result == ⟨state, .ignore⟩) "command admitted for a different exact owner"

def main : IO Unit := do
  testCommitted
  testExternalCancellation
  testDeadline
  testTickets
