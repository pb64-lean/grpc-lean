import Lean

/-
  ProofTransport.lean - Generic, application-agnostic proof verifier.

  This module is the trust boundary for the proof-carrying-message
  protocol. Clients hand it two Lean source strings:

    * `proofTerm` - the proof term shipped on the wire
    * `propTerm`  - the proposition the client expects the proof to attest

  The verifier wraps them as

    theorem __proof_transport_check : (propTerm) := (proofTerm)

  and elaborates that declaration in-process with `Lean.Elab.process`.
  Success means the frontend and kernel accepted the proof against the
  expected type.

  The verifier imports `Init` once at module initialization and reuses
  that immutable environment for every check. The embedding executable
  must initialize Lean the same way Lean's generated `main` does:
  `lean_initialize`, module initializers, `lean_io_mark_end_initialization`,
  and `lean_init_task_manager`.

  This module knows nothing about RPCs, traits, or message types. Both
  `proofTerm` and `propTerm` are opaque transport - Lean source strings
  that the verifier hands verbatim to the kernel. No per-RPC validation
  logic, no shared trait registry.
-/

namespace ProofTransport

open Lean

private def checkName : Name := `__proof_transport_check

private def checkFileName : String := "<proof-transport>"

/-- The diagnostic probe and the verifier use the same immutable environment. -/
initialize verifierEnv : Except String Environment ← do
  try
    Lean.initSearchPath (← Lean.findSysroot)
    -- Load Init's syntax, instances and tactics once, during single-threaded
    -- startup. The imported environment lives for the entire process.
    unsafe Lean.enableInitializersExecution
    let env ← Lean.importModules #[{ module := `Init }] {} (loadExts := true) (leakEnv := true)
    pure (.ok env)
  catch e =>
    pure (.error (toString e))

private def checkSource (proofTerm propTerm : String) : String :=
  s!"theorem {checkName} : ({propTerm}) := ({proofTerm})\n"

/-- Check a proof produced by the local example service. Reject warnings,
errors and axiom dependencies. Keep embedded user data out of diagnostics. -/
def verifyProof (proofTerm propTerm : String) : IO Bool := do
  match verifierEnv with
  | Except.error err =>
      IO.eprintln s!"[ProofTransport] verifier initialization failed: {err}"
      return false
  | Except.ok env =>
      let source := checkSource proofTerm propTerm
      try
        let (checked, messages) ← Lean.Elab.process source env {} (some checkFileName)
        unless checked.contains checkName && messages.toList.isEmpty do return false
        let (axioms, _) ← Core.CoreM.toIO (collectAxioms checkName)
          { fileName := checkFileName, fileMap := default } { env := checked }
        return axioms.isEmpty
      catch _ =>
        return false

end ProofTransport
