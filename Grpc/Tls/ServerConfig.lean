module

public import Http2.Tls.Session
import Grpc.Internal.Async

public section

namespace Grpc.Tls.ServerConfig

open _root_.Tls
open Std.Async

/-- Check the listener's credentials before binding. A typed identity supplies
both the chain and its matching signing key. -/
def validateIdentity (chain : Array ByteArray) (seed : ByteArray)
    (identity? : Option Identity) : IO Unit := do
  match identity? with
  | some identity =>
      unless identity.purpose == .serverAuth do
        throw (IO.userError "TLS server identity has the wrong certificate purpose")
  | none =>
      unless !chain.isEmpty && chain.all (!·.isEmpty) && seed.size == 32 do
        throw (IO.userError
          "TLS server requires an identity or a nonempty certificate chain and a 32-byte Ed25519 seed")
      let now := (← Std.Time.Timestamp.now).toSecondsSinceUnixEpoch.toInt
      if let .error reason := Identity.create chain seed .serverAuth now then
        throw (IO.userError s!"invalid TLS server identity: {reason}")

/-- Build one handshake for either listener. The TLS engine requests a missing
key share with HelloRetryRequest, including when it prefers the hybrid group. -/
def fresh (alpn : String) (chain : Array ByteArray) (seed : ByteArray)
    (identity? : Option Identity) (clientAuth? : Option Server.ClientAuthPolicy)
    (requireAlpn : Bool := false) :
    IO Server.Config := do
  let (certificateChain, signingKey) := match identity? with
    | some identity => (identity.certificateChain, identity.signingKey)
    | none => (chain, Signing.Key.ed25519 seed)
  let features ← HaclStar.AesGcm.hardwareFeatures
  pure {
    serverRandom := ← HaclStar.Random.bytes 32
    x25519Private := ← HaclStar.Random.sampleX25519Private
    mlkemEntropy := some (← HaclStar.Random.sampleMLKEMCoins)
    p256Private := some (← HaclStar.Random.sampleScalar .p256)
    p384Private := some (← HaclStar.Random.sampleScalar .p384)
    certificateChain
    signingKey
    signingEntropy := ← Http2.Tls.signingEntropy signingKey
    alpnProtocols := [alpn]
    requireAlpn
    clientAuth := ← clientAuth?.mapM fun policy => do
      pure { policy with now := (← Std.Time.Timestamp.now).toSecondsSinceUnixEpoch.toInt }
    cipherSuites := CipherSuite.all
    hasAesGcmHardware := features &&& 0x0f == 0x0f
  }

/-- Start the deadline before sampling the client certificate verification
time. A single token interrupts every handshake read and write, including a
blocked server flight. Disarm and join the timer before handing off the session. -/
def establish (client : TCP.Socket.Client) (makeConfig : IO Server.Config)
    (readSize : UInt64) (timeoutMs : Nat) (stopToken : Std.CancellationToken)
    (shutdownToken? : Option Std.CancellationToken := none)
    (writerLimits : Http2.WriterLimits := {}) :
    Async (Http2.Tls.ServerSession × ByteArray) := do
  let parents := #[stopToken] ++ shutdownToken?.toArray
  let cancelled := IO.userError "TLS server handshake cancelled"
  let timedOut := IO.userError "TLS handshake timed out"
  if ← parents.anyM (·.isCancelled) then throw cancelled
  let deadline := (← IO.monoMsNow) + timeoutMs
  let config ← makeConfig
  let remaining := deadline - (← IO.monoMsNow)
  if remaining == 0 then throw timedOut
  let stop ← Std.CancellationToken.new
  let timer ← Selector.sleep (Std.Time.Millisecond.Offset.ofNat remaining)
  let watcher ← Async.toIO do
    let events := parents.map fun parent =>
      Selectable.case (Grpc.Internal.safeTokenSelector parent) fun _ =>
        discard <| Http2.CancellationToken.cancel stop .shutdown
    Selectable.one <| events ++ #[
      .case timer fun _ => discard <| Http2.CancellationToken.cancel stop .deadline,
      .case (Grpc.Internal.safeTokenSelector stop) fun _ => pure ()
    ]
  let (session, leftover) ← try
      Http2.Tls.ServerSession.establishWithLeftover client config readSize (some stop) writerLimits
    catch err =>
      if (← stop.getCancellationReason) == some .deadline then throw timedOut
      throw err
    finally
      discard <| Http2.CancellationToken.cancel stop
      Async.ofAsyncTask watcher
  -- A ready socket can win selection concurrently with cancellation. Retire
  -- the unpublished writer here and leave socket shutdown to the caller.
  let expired := (← IO.monoMsNow) >= deadline || (← stop.getCancellationReason) == some .deadline
  if expired || (← parents.anyM (·.isCancelled)) then
    session.abort
    session.drainWriter
    throw (if expired then timedOut else cancelled)
  return (session, leftover)

end Grpc.Tls.ServerConfig
