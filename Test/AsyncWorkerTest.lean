import Grpc

open Grpc Std.Async

namespace Test.AsyncWorker

private def expect (condition : Bool) (message : String) : IO Unit := do
  unless condition do throw (IO.userError message)

private def unwrap [Repr ε] (result : Except ε α) : IO α :=
  match result with
  | .ok value => pure value
  | .error err => throw (IO.userError (repr err).pretty)

private def waitFor (message : String) (done : IO Bool) : IO Unit := do
  for _ in [:5000] do
    if ← done then return
    IO.sleep 1
  throw (IO.userError message)

private def numberOfThreads : IO (Option Nat) := do
  let path := System.FilePath.mk "/proc/self/task"
  if ← path.isDir then return some (← path.readDir).size
  return none

private def echo : MethodName := ⟨"lean.test.Worker", "Echo"⟩

private def frame (kind : _root_.Http2.FrameType) (flags : UInt8)
    (streamId : Nat) (payload : ByteArray) : IO ByteArray :=
  unwrap <| _root_.Http2.Frame.encode {
    header := { length := payload.size, frameType := kind, flags, streamId }, payload }

/-- The release promise stays unresolved until all handlers have started.
A synchronous IO.wait can still make progress by growing the runtime pool,
so Linux also checks the live thread count at the barrier. -/
private def runBatch (timed effectful : Bool) : IO Unit := do
  let count := 48
  let release ← IO.Promise.new
  let authorize ← IO.Promise.new
  let entered ← IO.mkRef 0
  let base ← IO.ofExcept <| Registry.empty.registerUnary echo fun request => do
    unless request.deadline.isSome == timed do throw (Status.internal "wrong deadline")
    entered.modify (· + 1)
    if timed then request.toRequestContext.awaitPromise release
    else GrpcM.awaitPromise release
    return { data := request.data, status := Status.ok }
  let registry := if effectful then
      base.withRequestHeaderAuthorizer fun entry ctx => do
        ctx.awaitPromise authorize
        pure (.accept entry.handler)
    else base
  let initial := Grpc.Http2.Connection.initialState
  let state ← Std.Mutex.new { initial with
    protocol := { initial.protocol with prefaceReceived := true, receivedSettings := true } }
  let emitted ← IO.mkRef (#[] : Array _root_.Http2.Frame)
  let headers := _root_.Http2.Headers.empty
    |>.insert ":method" "POST" |>.insert ":scheme" "http"
    |>.insert ":authority" "localhost" |>.insert ":path" echo.path
    |>.insert "content-type" "application/grpc" |>.insert "te" "trailers"
  let headers := if timed then headers.insert "grpc-timeout" "30S" else headers
  let mut hpack := ({} : _root_.Http2.Hpack.State)
  let mut wire := ByteArray.empty
  let body ← unwrap (Message.encode { data := "async".toUTF8 })
  for i in [:count] do
    let id := 2 * i + 1
    let (block, next) ← unwrap (_root_.Http2.Hpack.encodeHeaderBlock hpack headers)
    hpack := next
    wire := wire ++ (← frame .headers _root_.Http2.FrameFlag.endHeaders id block)
    wire := wire ++ (← frame .data _root_.Http2.FrameFlag.endStream id body)
  let baseline ← numberOfThreads
  try
    let reading ← Async.toIO <| Grpc.Http2.Connection.processBytesSharedWithOwned registry
      state wire (fun frames => emitted.modify (· ++ frames))
    waitFor "reader stalled behind authorization or a handler" (IO.hasFinished reading)
    discard <| unwrap (← reading.block)
    if effectful then
      expect ((← entered.get) == 0) "staged DATA ran an unauthorized handler"
      expect ((← state.atomically get).streams.size == count) "reader lost staged DATA"
    authorize.resolve ()
    waitFor "handlers starved waiting for the shared promise" do return (← entered.get) == count
    let suspended ← state.atomically get
    expect (suspended.activeDispatches.size == count && suspended.callTasksStarted == count &&
        suspended.retiringTasksStarted == 0) "expected a single task for each suspended call"
    if let some scheduler := suspended.deadlineScheduler then
      expect (timed && (← scheduler.registrationCount) == count) "wrong number of deadline owners"
    else expect (!timed) "timed call has no scheduler"
    if let some before := baseline then
      if let some after ← numberOfThreads then
        expect (after ≤ before + 8) s!"48 waits grew the two-worker pool from {before} to {after}"
    release.resolve ()
    waitFor "published calls did not finish" do
      return (← state.atomically get).activeDispatches.isEmpty
    for dispatch in suspended.activeDispatches do dispatch.task.block
    let final ← state.atomically get
    expect (final.callTasksStarted == count && final.retiringTasksStarted == 0 &&
        final.retiringCalls.isEmpty && final.pendingWrites == 0 && final.pendingResponses.isEmpty)
      "normal completion allocated retirement work or retained a response"
    if let some scheduler := final.deadlineScheduler then
      expect ((← scheduler.registrationCount) == 0) "completed call retained its deadline"
    let frames ← emitted.get
    for i in [:count] do
      let response := frames.filter (·.header.streamId == 2 * i + 1)
      expect (response.size == 3 && response[1]!.header.frameType == .data &&
          response[1]!.payload == body && response[2]!.header.frameType == .headers &&
          _root_.Http2.FrameFlag.has response[2]!.header.flags _root_.Http2.FrameFlag.endStream)
        "lost, duplicated, or truncated unary response"
  finally
    authorize.resolve ()
    release.resolve ()
    discard <| (Grpc.Http2.Connection.cancelActiveSharedOwned state).block

private def codec (bytes : ByteArray) : Except Unit ByteArray := .ok bytes

/-- Hold all 48 calls inside real server handlers. Each managed monitor
must be live at the measurement point and detached by the joined result. -/
private def runManagedBatch : IO Unit := do
  let count := 48
  let release ← IO.Promise.new (α := Unit)
  let entered ← IO.mkRef 0
  let parent ← Cancellation.create
  let registry ← unwrap <| Registry.empty.registerUnary echo fun request => do
    unless request.data.isEmpty do
      entered.modify (· + 1)
      request.toRequestContext.awaitPromise release
    return { data := request.data }
  let server ← Server.serve registry {
    address := Server.loopback 0, maxConcurrentStreams := some count }
  try
    let .v4 address := server.localAddress | throw (IO.userError "expected IPv4 loopback")
    let endpoint ← unwrap <| Endpoint.parse s!"http://127.0.0.1:{address.port}"
    let channel ← ManagedChannel.create { endpoint }
    try
      -- Warm the initial connection and native timer loop before sampling.
      discard <| unwrap (← (channel.unaryAsync echo codec codec .empty).block)
      let baseline ← numberOfThreads
      let mut tasks := #[]
      for i in [:count] do
        let task ← Async.toIO <| channel.unaryAsync echo codec codec (toString i).toUTF8
          { scope := { cancellation := some parent.signal } }
        tasks := tasks.push task
      waitFor "managed invocations starved the two-worker pool" do
        return (← entered.get) == count
      expect ((← Cancellation.TestSupport.registeredWaiters parent) == count)
        "managed monitors did not retain one parent registration per active call"
      if let some before := baseline then
        if let some after ← numberOfThreads then
          expect (after ≤ before + 8)
            s!"48 managed calls grew the two-worker pool from {before} to {after}"
      release.resolve ()
      for task in tasks, i in [:count] do
        let response ← unwrap (← task.block)
        expect (response == (toString i).toUTF8) "managed batch returned the wrong response"
      expect ((← Cancellation.TestSupport.registeredWaiters parent) == 0)
        "completed managed calls retained parent registrations"
    finally
      release.resolve ()
      parent.cancel
      discard <| unwrap (← channel.closeAsync.block)
  finally
    Server.shutdown server
    Server.wait server (some 0)

def run : IO Unit := do
  runManagedBatch
  for effectful in [false, true] do
    for timed in [false, true] do runBatch timed effectful

end Test.AsyncWorker

def main (args : List String) : IO Unit := do
  if args == ["--worker"] then return ← Test.AsyncWorker.run
  let result ← IO.Process.output {
    cmd := (← IO.appPath).toString
    args := #["--worker"]
    env := #[("LEAN_NUM_THREADS", some "2")] }
  unless result.exitCode == 0 do
    throw (IO.userError s!"two-worker child failed ({result.exitCode}) {result.stderr}{result.stdout}")
