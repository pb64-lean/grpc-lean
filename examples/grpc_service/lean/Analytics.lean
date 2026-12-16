import GrpcServiceExample.analytics_service
import GrpcServiceExample.user_service
import ProofTransport
import UserService

namespace Analytics

private abbrev VerifyResponse := _root_.«emailanalytics».«VerifyResponse»

def verifyUserEmailGroup (userId : UInt64) : IO VerifyResponse := do
  let resp ← UserService.getUserWithEmailMatches userId
  if !resp.found then
    throw (IO.userError s!"UserService returned not-found for user {userId}")

  let some user := resp.user
    | throw (IO.userError "UserService response was found but omitted user")
  let some proof := resp.proof
    | throw (IO.userError "UserService response omitted proof envelope")

  -- Reconstruct the claim locally. The envelope's prop_term is untrusted.
  let expectedProp := UserService.emailMatchPropSource userId user resp.email_matches
  IO.eprintln s!"[Analytics] queried user {userId}, UserService returned id={user.id}"

  let verified ← ProofTransport.verifyProof proof.proof_term expectedProp
  if verified then
    IO.eprintln s!"[Analytics] VERIFIED: kernel accepted the proof"
    pure {}
  else
    throw (IO.userError "proof verification failed")

end Analytics
