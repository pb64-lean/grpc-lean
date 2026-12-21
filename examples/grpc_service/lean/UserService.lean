import Grpc
import GrpcServiceExample.user_service
import Handlers

namespace UserService

private abbrev ProofEnvelope := _root_.«userservice».«ProofEnvelope»
private abbrev GetUserWithEmailMatchesResponse :=
  _root_.«userservice».«GetUserWithEmailMatchesResponse»

/-! ## UserService implementation

The PostgreSQL repository is still implemented through C++ FFI, but the gRPC
server surface is pure Lean: generated protobuf records are constructed in
Lean and registered through the generated pure-Lean service bindings.
-/

/-- Both services build the statement from the actual records. Render emails
as quoted Lean string literals. The claim covers every returned match, without
asserting that the database returned all possible matches. -/
def emailMatchPropSource (queriedId : UInt64) (user : userservice.User)
    (group : Array userservice.User) : String :=
  -- Keep both list spines short during reduction, including for large groups.
  let width := Nat.sqrt group.size + 1
  let batches := (List.range ((group.size + width - 1) / width)).map fun i =>
    (group.extract (i * width) ((i + 1) * width)).toList.map fun m => (m.id, m.email)
  s!"({user.id} : UInt64) = {queriedId} ∧ \
    ∀ batch ∈ ({reprStr batches} : List (List (UInt64 × String))), \
    ∀ m ∈ batch, m.1 ≠ {queriedId} ∧ m.2 = {reprStr user.email}"

def emailMatchProofSource (returnedId : UInt64) : String :=
  -- Ask the kernel to check the decision procedure directly.
  s!"⟨@Eq.refl UInt64 ({returnedId} : UInt64), by decide +kernel⟩"

def liftRepository (action : IO α) : Grpc.GrpcM α :=
  Grpc.GrpcM.ofAsyncExcept do
    try
      pure (.ok (← action))
    catch
      | .invalidArgument _ _ message => pure (.error (Grpc.Status.invalidArgument message))
      | e => pure (.error (Grpc.Status.ofIOError e))

def getUserWithEmailMatches (userId : UInt64) :
    IO GetUserWithEmailMatchesResponse := do
  let resp ← Handlers.userRepositoryGetUserWithEmailMatches userId
  if resp.found then
    match resp.user with
    | some user =>
        let envelope : ProofEnvelope := {
          proof_term := emailMatchProofSource user.id
          prop_term := emailMatchPropSource userId user resp.email_matches
        }
        pure { resp with proof := some envelope }
    | none => pure resp
  else
    pure resp

def service : _root_.«userservice».«UserService» := {
  handleCreateUser := fun _ req =>
    liftRepository <| Handlers.userRepositoryCreateUser req.username req.email

  handleGetUser := fun _ req =>
    liftRepository <| Handlers.userRepositoryGetUser req.user_id

  handleUpdateUser := fun _ req =>
    liftRepository <|
      Handlers.userRepositoryUpdateUser req.user_id req.username req.email req.status

  handleDeleteUser := fun _ req =>
    liftRepository <| Handlers.userRepositoryDeleteUser req.user_id

  handleListUsers := fun _ req =>
    liftRepository <|
      Handlers.userRepositoryListUsers req.limit req.offset req.status_filter

  handleGetUserWithEmailMatches := fun _ req =>
    liftRepository <| getUserWithEmailMatches req.user_id
}

end UserService
