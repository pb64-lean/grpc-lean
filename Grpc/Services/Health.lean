module

public import Grpc.Server
public import Protobuf.Encoding
public import Std.Sync.Mutex

public section

namespace Grpc
namespace Services
namespace Health

namespace Wire

abbrev ProtoMessage := Protobuf.Encoding.Message
abbrev ProtoError := Protobuf.Encoding.ProtoError

private def decodeProtoMessage (bytes : ByteArray) : Except ProtoError ProtoMessage := do
  Protobuf.Encoding.protoDecodeParseResultExcept
    (Binary.Get.run (Binary.getThe ProtoMessage) bytes).toExcept

private def encodeProtoMessage (message : ProtoMessage) : Except ProtoError ByteArray := do
  message.validate
  pure (Binary.Put.run (Binary.put message))

private def setStringIfNotEmpty (message : ProtoMessage) (fieldNum : Nat) (value : String) :
    Except ProtoError ProtoMessage := do
  if value.isEmpty then
    pure message
  else
    let value ← Protobuf.Encoding.ProtoVal.ofString value
    pure (message.set fieldNum value)

private def setInt32IfNonZero (message : ProtoMessage) (fieldNum : Nat) (value : Int32) :
    Except ProtoError ProtoMessage := do
  if value == 0 then
    pure message
  else
    let value ← Protobuf.Encoding.ProtoVal.ofVarint_int32 value
    pure (message.set fieldNum value)

end Wire

open Wire

def serviceName : String :=
  "grpc.health.v1.Health"

def checkMethodName : MethodName :=
  { service := serviceName, method := "Check" }

def watchMethodName : MethodName :=
  { service := serviceName, method := "Watch" }

/-- `grpc.health.v1.HealthCheckResponse.ServingStatus`. -/
inductive ServingStatus where
  | unknown
  | serving
  | notServing
  | serviceUnknown
  deriving Inhabited, Repr, DecidableEq

namespace ServingStatus

def toInt32 : ServingStatus -> Int32
  | .unknown => 0
  | .serving => 1
  | .notServing => 2
  | .serviceUnknown => 3

def ofInt32 : Int32 -> ServingStatus
  | 1 => .serving
  | 2 => .notServing
  | 3 => .serviceUnknown
  | _ => .unknown

end ServingStatus

/-- `grpc.health.v1.HealthCheckRequest`. -/
structure CheckRequest where
  service : String := ""
  deriving Inhabited, Repr, DecidableEq

namespace CheckRequest

def fromMessage (message : ProtoMessage) : Except ProtoError CheckRequest := do
  pure { service := (← message.getString? 1).getD "" }

def toMessage (request : CheckRequest) : Except ProtoError ProtoMessage := do
  setStringIfNotEmpty Protobuf.Encoding.Message.empty 1 request.service

def decode (bytes : ByteArray) : Except ProtoError CheckRequest := do
  fromMessage (← decodeProtoMessage bytes)

def encode (request : CheckRequest) : Except ProtoError ByteArray := do
  encodeProtoMessage (← toMessage request)

end CheckRequest

/-- `grpc.health.v1.HealthCheckResponse`. -/
structure CheckResponse where
  status : ServingStatus := .unknown
  deriving Inhabited, Repr, DecidableEq

namespace CheckResponse

def fromMessage (message : ProtoMessage) : Except ProtoError CheckResponse := do
  pure { status := ServingStatus.ofInt32 ((← message.getVarint_int32? 1).getD 0) }

def toMessage (response : CheckResponse) : Except ProtoError ProtoMessage := do
  setInt32IfNonZero Protobuf.Encoding.Message.empty 1 response.status.toInt32

def decode (bytes : ByteArray) : Except ProtoError CheckResponse := do
  fromMessage (← decodeProtoMessage bytes)

def encode (response : CheckResponse) : Except ProtoError ByteArray := do
  encodeProtoMessage (← toMessage response)

end CheckResponse

private structure WatcherId where
  value : Nat
  deriving BEq, DecidableEq

private structure Watcher where
  id : WatcherId
  service : String
  producer : MessageStream.Producer CheckResponse

private structure State where
  statuses : Array (String × ServingStatus) := #[("", .serving)]
  watchers : Array Watcher := #[]
  nextWatcherId : Nat := 0
  terminal : Bool := false

/--
A mutable registry backing the standard `grpc.health.v1.Health` service.

The overall server status (the empty service name) starts as SERVING. Watchers
receive the current status immediately and a new message on every subsequent
status change for the watched service. Updates are pushed through unbounded
in-process channels, so `setStatus` never blocks on slow watchers; watchers
are assigned monotonically increasing identities and are removed from this
registry before their stream cancellation returns. The mutex serializes the
initial value, status changes, and exact watcher removal, so neither a
concurrent update nor a cancelled stream can resurrect or overwrite another
watcher's ownership.
-/
structure Service where
  private mk ::
  private state : Std.Mutex State

namespace Service

def new : IO Service := do
  pure { state := ← Std.Mutex.new {} }

private def lookupStatus? (state : State) (service : String) : Option ServingStatus :=
  state.statuses.findSome? fun entry =>
    if entry.1 == service then some entry.2 else none

private def setStatusEntry (statuses : Array (String × ServingStatus)) (service : String)
    (status : ServingStatus) : Array (String × ServingStatus) :=
  if statuses.any (fun entry => entry.1 == service) then
    statuses.map fun entry => if entry.1 == service then (service, status) else entry
  else
    statuses.push (service, status)

/-- Enqueue under the registry mutex to order the initial status, updates and
removal. A wake can resume a watcher that immediately re-enters the registry.
Return every wake to the caller, including those from failed admissions. -/
private def notifyWatchers (watchers : Array Watcher) (service : String) (status : ServingStatus) :
    BaseIO (Array Watcher × Array (BaseIO Unit)) := do
  let mut alive := #[]
  let mut wakes := #[]
  for watcher in watchers do
    if watcher.service == service then
      let (result, wake) ← watcher.producer.trySendDeferred { status }
      wakes := wakes.push wake
      if let .ok true := result then alive := alive.push watcher
    else
      alive := alive.push watcher
  pure (alive, wakes)

def setStatus (health : Service) (service : String) (status : ServingStatus) : IO Unit := do
  let wakes ← health.state.atomically do
    let state ← get
    if state.terminal || lookupStatus? state service == some status then return #[]
    let (watchers, wakes) ← notifyWatchers state.watchers service status
    set { state with statuses := setStatusEntry state.statuses service status, watchers }
    pure wakes
  for wake in wakes do wake

def setServing (health : Service) (service : String) : IO Unit :=
  health.setStatus service .serving

def setNotServing (health : Service) (service : String) : IO Unit :=
  health.setStatus service .notServing

/--
Atomically enter the terminal state: mark every registered service (including
the overall server status) NOT_SERVING and ignore all later status mutations.
-/
def shutdown (health : Service) : IO Unit := do
  let wakes ← health.state.atomically do
    let state ← get
    if state.terminal then return #[]
    let mut watchers := state.watchers
    let mut wakes := #[]
    for (service, status) in state.statuses do
      if status != .notServing then
        let (alive, pending) ← notifyWatchers watchers service .notServing
        watchers := alive
        wakes := wakes ++ pending
    set { state with
      statuses := state.statuses.map fun (entry : String × ServingStatus) => (entry.1, .notServing)
      watchers
      terminal := true }
    pure wakes
  for wake in wakes do wake

def checkStatus? (health : Service) (service : String) : IO (Option ServingStatus) := do
  health.state.atomically do
    pure (lookupStatus? (← get) service)

/-- Number of currently retained Watch streams, for bounded-owner diagnostics. -/
def activeWatcherCount (health : Service) : IO Nat := do
  health.state.atomically do
    pure (← get).watchers.size

def check (health : Service) (request : CheckRequest) : GrpcM CheckResponse := do
  match ← health.checkStatus? request.service with
  | some status => pure { status := status }
  | none => throw (Status.error .notFound s!"unknown service: {request.service}")

private def removeWatcher (health : Service) (id : WatcherId) : IO Unit := do
  health.state.atomically do
    modify fun state => {
      state with watchers := state.watchers.filter fun watcher => watcher.id != id
    }

def watch (health : Service) (request : CheckRequest)
    (cancellation : Option CancellationSignal := none) : GrpcM (MessageStream CheckResponse) := do
  let producer ← MessageStream.pipe (α := CheckResponse) none cancellation
  let (registered, wake) ← GrpcM.ofIO <| health.state.atomically do
    let state ← get
    let id : WatcherId := { value := state.nextWatcherId }
    let watcher : Watcher := { id, service := request.service, producer }
    let (result, wake) ← producer.trySendDeferred {
      status := (lookupStatus? state request.service).getD .serviceUnknown }
    match result with
    | .error status => pure (Except.error status, wake)
    | .ok false => pure (Except.error (Status.internal "unbounded watcher full"), wake)
    | .ok true =>
        set { state with watchers := state.watchers.push watcher, nextWatcherId := state.nextWatcherId + 1 }
        pure (Except.ok id, wake)
  wake
  let id ← GrpcM.ofExcept registered
  let cancel : GrpcM Unit := do
    health.removeWatcher id
    producer.cancel
  pure {
    recv? := do
      try producer.stream.recv?
      catch status =>
        cancel
        throw status
    cancel
  }

def registerWith (health : Service) (registry : Registry) : Except DuplicateMethod Registry := do
  let registry ← registry.registerUnaryCodec checkMethodName CheckRequest.decode CheckResponse.encode
    (fun _ => health.check)
  registry.registerServerStreamingCodec watchMethodName CheckRequest.decode CheckResponse.encode
    (fun ctx request => health.watch request (some ctx.cancellation))

end Service

/-- Create a health service and register both methods atomically. -/
def register (registry : Registry) : IO (Except DuplicateMethod (Service × Registry)) := do
  let health ← Service.new
  pure ((health.registerWith registry).map fun result => (health, result))

end Health
end Services
end Grpc
