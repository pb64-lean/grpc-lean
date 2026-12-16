import UserService
import ProofTransport

def main : IO Unit := do
  let user : userservice.User := { id := 17, email := "a\"b\\c@例.example" }
  let other := { user with id := 18 }
  let proof := UserService.emailMatchProofSource user.id
  let check := fun (id : UInt64) (rows : Array userservice.User) (expected : Bool) => do
    let claim := UserService.emailMatchPropSource id user rows
    unless (← ProofTransport.verifyProof proof claim) == expected do
      throw (IO.userError s!"unexpected verification result for id={id}, matches={rows.size}")
  check user.id #[] true
  check user.id #[other, { other with id := 19 }] true
  check user.id #[other, { other with id := 19, email := "different@example.org" }] false
  check user.id #[user] false
  check 42 #[other] false
  let group := (Array.range 1024).map fun i => { other with id := other.id + i.toUInt64 }
  for n in [256, 512, 1024] do
    check user.id (group.extract 0 n) true
    IO.println s!"Verified {n} email matches with zero axioms"
  -- Check the last row of a partially filled batch as well.
  check user.id ((group.extract 0 255).push user) false
  let claim := UserService.emailMatchPropSource user.id user #[other]
  if ← ProofTransport.verifyProof (UserService.emailMatchProofSource other.id) claim then
    throw (IO.userError "accepted a proof for the wrong user")
  if ← ProofTransport.verifyProof "propext Iff.rfl" "True = True" then
    throw (IO.userError "accepted a proof depending on propext")
