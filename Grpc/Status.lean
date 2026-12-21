module

public import Std.Async.Basic
public import Http2.Error

public section

namespace Grpc

inductive Code where
  | ok
  | cancelled
  | unknown
  | invalidArgument
  | deadlineExceeded
  | notFound
  | alreadyExists
  | permissionDenied
  | resourceExhausted
  | failedPrecondition
  | aborted
  | outOfRange
  | unimplemented
  | internal
  | unavailable
  | dataLoss
  | unauthenticated
  deriving Inhabited, Repr, DecidableEq

namespace Code

def toNat : Code -> Nat
  | .ok => 0
  | .cancelled => 1
  | .unknown => 2
  | .invalidArgument => 3
  | .deadlineExceeded => 4
  | .notFound => 5
  | .alreadyExists => 6
  | .permissionDenied => 7
  | .resourceExhausted => 8
  | .failedPrecondition => 9
  | .aborted => 10
  | .outOfRange => 11
  | .unimplemented => 12
  | .internal => 13
  | .unavailable => 14
  | .dataLoss => 15
  | .unauthenticated => 16

def ofNat? : Nat -> Option Code
  | 0 => some .ok
  | 1 => some .cancelled
  | 2 => some .unknown
  | 3 => some .invalidArgument
  | 4 => some .deadlineExceeded
  | 5 => some .notFound
  | 6 => some .alreadyExists
  | 7 => some .permissionDenied
  | 8 => some .resourceExhausted
  | 9 => some .failedPrecondition
  | 10 => some .aborted
  | 11 => some .outOfRange
  | 12 => some .unimplemented
  | 13 => some .internal
  | 14 => some .unavailable
  | 15 => some .dataLoss
  | 16 => some .unauthenticated
  | _ => none

def ofString? (s : String) : Option Code :=
  s.toNat?.bind ofNat?

def toHeaderValue (code : Code) : String :=
  toString code.toNat

def defaultMessage : Code -> String
  | .ok => "OK"
  | .cancelled => "Cancelled"
  | .unknown => "Unknown"
  | .invalidArgument => "Invalid argument"
  | .deadlineExceeded => "Deadline exceeded"
  | .notFound => "Not found"
  | .alreadyExists => "Already exists"
  | .permissionDenied => "Permission denied"
  | .resourceExhausted => "Resource exhausted"
  | .failedPrecondition => "Failed precondition"
  | .aborted => "Aborted"
  | .outOfRange => "Out of range"
  | .unimplemented => "Unimplemented"
  | .internal => "Internal"
  | .unavailable => "Unavailable"
  | .dataLoss => "Data loss"
  | .unauthenticated => "Unauthenticated"

end Code

instance : ToString Code where
  toString code := code.toHeaderValue

structure Status where
  code : Code
  message : Option String := none
  deriving Inhabited, Repr, DecidableEq

namespace Status

def ok : Status := { code := .ok }

def error (code : Code) (message : String) : Status :=
  { code := code, message := some message }

def cancelled (message : String) : Status :=
  error .cancelled message

def unknown (message : String) : Status :=
  error .unknown message

def isOk (status : Status) : Bool :=
  status.code == .ok

def messageD (status : Status) : String :=
  status.message.getD status.code.defaultMessage

def internal (message : String) : Status :=
  error .internal message

def invalidArgument (message : String) : Status :=
  error .invalidArgument message

def deadlineExceeded (message : String) : Status :=
  error .deadlineExceeded message

def resourceExhausted (message : String) : Status :=
  error .resourceExhausted message

/-- Translate a protocol-foundation failure only where it crosses into the
gRPC status domain. Wire errors remain transport-internal; rejected local
inputs retain the argument/resource distinction exposed by the foundation. -/
def ofHttp2Error (error : Http2.Error) : Status :=
  match error.scope, error.code with
  | .localInput, .protocolError => invalidArgument error.message
  | .localInput, .enhanceYourCalm => resourceExhausted error.message
  | _, _ => internal error.message

def unimplemented (message : String) : Status :=
  error .unimplemented message

def dispatchCancelledMessage : String :=
  "gRPC stream dispatch was cancelled"

def ofIOError (err : IO.Error) : Status :=
  match err with
  | .interrupted _ _ _ => cancelled (toString err)
  | .timeExpired _ _ => deadlineExceeded (toString err)
  | .resourceExhausted _ _ _ => resourceExhausted (toString err)
  | .userError message =>
      if message == dispatchCancelledMessage then
        cancelled message
      else
        unknown (toString err)
  | _ => unknown (toString err)

end Status

open Std.Async

/-- One server execution monad. An application status stays distinct from
an IO failure until a gRPC boundary translates that failure. -/
abbrev GrpcM := ExceptT Status Std.Async.Async

namespace GrpcM

def ofExcept (result : Except Status α) : GrpcM α :=
  ExceptT.mk (pure result)

/-- Only repackage the result on the completing thread. Scheduling each
pure wrapper separately adds a worker wakeup at every nested catch boundary.
The next application bind still uses the normal Async scheduler. -/
private def liftResult (action : Async α) (ok : α → Except Status β) : GrpcM β :=
  ExceptT.mk <| BaseAsync.map (α := Except IO.Error α) (β := Except IO.Error (Except Status β))
    (fun
      | .ok value => .ok (ok value)
      | .error error => .ok (.error (Status.ofIOError error))) action (sync := true)

def ofAsyncExcept (action : Async (Except Status α)) : GrpcM α :=
  liftResult action id

def ofAsync (action : Async α) : GrpcM α :=
  liftResult action Except.ok

def ofIO (action : IO α) : GrpcM α :=
  ofAsync (do action)

/-- Suspend on a promise without attaching a cancellation observer. A
dropped promise is a typed failure. Use RequestContext.awaitPromise to
withdraw from a wait when the call is cancelled. -/
def awaitPromise (promise : IO.Promise α) : GrpcM α :=
  ExceptT.mk do
    let result := promise.result?
    if ← IO.hasFinished result then return decode result.get
    Async.ofAsyncTask (result.map (sync := true) fun value => .ok (decode value))
where
  decode : Option α → Except Status α
    | some value => .ok value
    | none => .error (Status.internal "gRPC promise was dropped")

/-- Translate uncaught IO errors, including ones raised after suspension. -/
def runCatching (action : GrpcM α) : Async (Except Status α) :=
  (ofAsyncExcept action.run).run

/-- Synchronous boundary for a top-level IO program. -/
def runBlocking (action : GrpcM α) : IO (Except Status α) :=
  action.runCatching.block

end GrpcM

end Grpc
