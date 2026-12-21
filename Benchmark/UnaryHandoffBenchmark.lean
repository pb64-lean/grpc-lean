import Grpc
import Std.Async.Process
import Std.Sync.Mutex

/-!
Unary echo with an independently scheduled resolver.

    bazel run //:unary_handoff_benchmark -- --connections 1 4 --modes direct wait continuation cancellable
    bazel run //:unary_handoff_benchmark -- --connections 0 --modes wait continuation

The driver runs a fresh copy of this binary for each server or local control.
Only that child gets the requested worker budget. The client uses a separate
Lean runtime, with one outstanding RPC per lane. Throughput and p99 include
client scheduling. CPU and voluntary switches come from the child process.
Peak threads are sampled every 20 ms on Linux and left blank elsewhere.
-/

open Grpc Std.Async

namespace Handoff

inductive Control where
  | direct | ready | wait | any | targeted
  deriving BEq

inductive Mode where
  | control (kind : Control)
  | continuation
  | cancellable

def parseMode (name : String) : IO Mode := do
  match name with
  | "direct" => pure (.control .direct)
  | "ready" => pure (.control .ready)
  | "wait" => pure (.control .wait)
  | "any" => pure (.control .any)
  | "targeted" => pure (.control .targeted)
  | "continuation" => pure .continuation
  | "cancellable" => pure .cancellable
  | _ => throw (IO.userError s!"unknown mode {name}")

structure Job where
  due : Nat
  complete : BaseIO Unit

/-- The resolver owns one dedicated thread, independent of the Lean worker pool.
Use a condition variable so even its idle wait is independent of task completion. -/
structure Resolver where
  queue : Std.Mutex (Std.Queue (Option Job))
  wake : Std.Condvar
  delayNs : Nat

def Resolver.push (r : Resolver) (job : Option Job) : BaseIO Unit := do
  r.queue.atomically do modify (·.enqueue job)
  r.wake.notifyOne

def Resolver.run (r : Resolver) : IO Unit := do
  repeat
    let job ← r.queue.atomicallyOnce r.wake (do return !(← get).isEmpty) do
      let some (job, rest) := (← get).dequeue? | unreachable!
      set rest
      pure job
    let some job := job | break
    -- Delay from submission. Requests submitted together can complete together.
    if r.delayNs != 0 then
      let remaining := job.due - (← IO.monoNanosNow)
      if remaining > 0 then IO.sleep ((remaining + 999999) / 1000000).toUInt32
    job.complete

def Resolver.submit (r : Resolver) (complete : BaseIO Unit) : BaseIO Unit := do
  let due ← if r.delayNs == 0 then pure 0 else do pure ((← IO.monoNanosNow) + r.delayNs)
  r.push (some { due, complete })

def Resolver.promise (r : Resolver) (data : ByteArray) : BaseIO (IO.Promise ByteArray) := do
  let p ← IO.Promise.new
  r.submit (p.resolve data)
  pure p

/-- Per-request notifyOne, still blocking the worker, without a task wait. -/
def targetedWait (r : Resolver) (data : ByteArray) : BaseIO ByteArray := do
  let slot ← Std.Mutex.new (none : Option ByteArray)
  let wake ← Std.Condvar.new
  r.submit do
    slot.atomically do set (some data)
    wake.notifyOne
  slot.atomicallyOnce wake (do return (← get).isSome) do
    let some value ← get | unreachable!
    pure value

def Control.run (mode : Control) (r : Resolver) (data : ByteArray) : IO ByteArray := do
  match mode with
  | .direct => return data
  | .targeted => return ← targetedWait r data
  | .ready | .wait | .any =>
    let p ← if mode == .ready then do
        let p ← IO.Promise.new
        p.resolve data
        pure p
      else r.promise data
    let value ← if mode == .any then IO.waitAny [p.result?] else IO.wait p.result?
    let some value := value | throw (IO.userError "dropped echo promise")
    return value

def codec (bytes : ByteArray) : Except String ByteArray := .ok bytes

def echoMethod : MethodName := ⟨"bench.Echo", "Call"⟩

/-- Use the actual handler for both kinds of async trial. Only local
cancellable trials need to supply their own per-call cancellation signal. -/
def echo (r : Resolver) (mode : Mode) (ctx? : Option RequestContext) (data : ByteArray) :
    GrpcM ByteArray := do
  match mode with
  | .control .direct => pure data
  | .control kind => GrpcM.ofIO (kind.run r data)
  | .continuation => GrpcM.awaitPromise (← r.promise data)
  | .cancellable =>
    let ctx ← match ctx? with
      | some ctx => pure ctx
      | none => do
        pure { method := echoMethod, metadata := _root_.Http2.Headers.empty
               cancellation := (← Cancellation.create).signal }
    ctx.awaitPromise (← r.promise data)

abbrev Call := Nat → ByteArray → Async ByteArray

inductive Phase where
  | warmup (calls : Nat)
  | measure (ms : Nat)

structure Result where
  samples : Array Nat
  elapsedNs : Nat

def Result.csv (r : Result) : String :=
  let sorted := r.samples.qsort (· < ·)
  let p99 := sorted[(99 * sorted.size - 1) / 100]!
  let rate := sorted.size.toFloat * 1e9 / r.elapsedNs.toFloat
  s!"{sorted.size},{rate},{p99.toFloat / 1e6}"

/-- Release all lanes together. Include the final drain, excluding the sort. -/
def runLanes (clients : Nat) (phase : Phase) (call : Call) : IO Result := do
  let start ← IO.Promise.new
  let mut lanes := #[]
  for i in [:clients] do
    let data := ByteArray.mk <| (Array.range 32).map fun j => (i >>> (8 * j)).toUInt8
    let lane : Async (Array Nat) := do
      let some begin ← Async.ofTask start.result? | throw (IO.userError "start gate dropped")
      let mut samples := #[]
      repeat
        let t ← IO.monoNanosNow
        match phase with
        | .warmup n => if samples.size >= n then break
        | .measure ms => if t >= begin + ms * 1000000 then break
        let reply ← call i data
        let elapsed := (← IO.monoNanosNow) - t
        unless reply == data do throw (IO.userError "echo mismatch")
        samples := samples.push elapsed
      return samples
    lanes := lanes.push (← lane.toIO)
  let begin ← IO.monoNanosNow
  start.resolve begin
  let groups ← lanes.mapM fun lane => do IO.wait lane
  let elapsed := (← IO.monoNanosNow) - begin
  let mut samples := #[]
  for group in groups do
    let times ← IO.ofExcept group
    if times.isEmpty then throw (IO.userError "trial too short for every lane to run")
    samples := samples ++ times
  return ⟨samples, elapsed⟩

def sendLine (line : String) : IO Unit := do
  IO.println line
  (← IO.getStdout).flush

/-- Child process counters, including all workers. CPU times are in milliseconds. -/
def usageSince (before : Std.IO.Process.ResourceUsageStats) (calls : Nat) : IO String := do
  let after ← Std.IO.Process.getResourceUsage
  let cpu := (after.cpuUserTime + after.cpuSystemTime) - (before.cpuUserTime + before.cpuSystemTime)
  let switches := after.voluntaryContextSwitches - before.voluntaryContextSwitches
  return s!"{cpu.val.toNat.toFloat * 1000 / calls.toFloat},{switches.toFloat / calls.toFloat}"

/-- Unwrap only the typed result inline, like AsyncTask.ofPurePromise.
An extra scheduled bind here would measure a second handoff in the driver. -/
private def localResult (result : Except IO.Error (Except Status ByteArray)) :
    Except IO.Error ByteArray :=
  result.bind fun value => value.mapError fun status => IO.userError (reprStr status)

/-- In local mode, submit a worker task per request and await its completion
asynchronously. This isolates the same resolver without the gRPC stack. -/
def localRun (r : Resolver) (mode : Mode) (clients ms : Nat) : IO Unit := do
  let before ← Std.IO.Process.getResourceUsage
  let result ← runLanes clients (.measure ms) fun _ data => do
    let action : Async ByteArray := do
      match mode with
      | .control kind => kind.run r data
      | .continuation | .cancellable =>
        BaseAsync.map localResult (echo r mode none data).runCatching (sync := true)
    Async.ofAsyncTask (← action.asTask)
  let usage ← usageSince before result.samples.size
  sendLine s!"{result.csv},{usage}"

/-- The two pipe messages bracket measurement, after warmup and before close.
Verify the number of independently connected clients at both boundaries. -/
def serve (r : Resolver) (mode : Mode) (connections : Nat) : IO Unit := do
  let registry ← IO.ofExcept <| Registry.empty.registerUnaryCodec echoMethod codec codec
    fun ctx data => echo r mode (some ctx) data
  let server ← Server.serve registry { address := Server.loopback 0 }
  try
    let some active := server.activeConnections | throw (IO.userError "unmanaged server")
    let checkConnections := do
      let n ← active.atomically do pure (← get).size
      unless n == connections do
        throw (IO.userError s!"expected {connections} connections, saw {n}")
    let .v4 address := server.localAddress | throw (IO.userError "expected IPv4")
    sendLine (toString address.port)
    let input ← IO.getStdin
    unless (← input.getLine).trimAscii == "start" do return
    checkConnections
    let before ← Std.IO.Process.getResourceUsage
    sendLine "ready"
    let some n := (← input.getLine).trimAscii.toString.toNat? | return
    checkConnections
    sendLine (← usageSince before n)
  finally
    Server.shutdown server
    Server.wait server

def childMain (name : String) (delay connections clients ms : Nat) : IO Unit := do
  let mode ← parseMode name
  let r : Resolver := ⟨← Std.Mutex.new ∅, ← Std.Condvar.new, delay * 1000000⟩
  let worker ← IO.asTask r.run .dedicated
  try
    if connections == 0 then localRun r mode clients ms
    else serve r mode connections
  finally
    r.push none
    if let .error e ← IO.wait worker then throw e

structure Config where
  clients : Nat := 32
  connections : List Nat := [1, 4]
  workers : List Nat := [32]
  modes : List String := ["direct", "wait", "continuation", "cancellable"]
  delays : List Nat := [1]
  timeout : Option String := none
  ms : Nat := 1000
  warmup : Nat := 40
  rounds : Nat := 1

def number (s : String) : IO Nat := do
  let some n := s.toNat? | throw (IO.userError s!"expected a natural number, got '{s}'")
  pure n

def parseArgs (args : List String) : IO Config := do
  let mut cfg : Config := {}
  let mut rest := args
  while !rest.isEmpty do
    let flag :: tail := rest | break
    let (values, remaining) := tail.span fun s => !s.startsWith "--"
    rest := remaining
    if values.isEmpty then throw (IO.userError s!"missing value for {flag}")
    match flag, values with
    | "--connections", vs => cfg := { cfg with connections := ← vs.mapM number }
    | "--workers", vs => cfg := { cfg with workers := ← vs.mapM number }
    | "--delay", vs => cfg := { cfg with delays := ← vs.mapM number }
    | "--modes", vs =>
      for m in vs do discard <| parseMode m
      cfg := { cfg with modes := vs }
    | "--clients", [v] => cfg := { cfg with clients := ← number v }
    | "--ms", [v] => cfg := { cfg with ms := ← number v }
    | "--warmup", [v] => cfg := { cfg with warmup := ← number v }
    | "--repeat", [v] => cfg := { cfg with rounds := ← number v }
    | "--timeout", [v] =>
      let raw := if v.toNat?.isSome then v ++ "S" else v
      let some t := Timeout.parse? raw | throw (IO.userError s!"invalid timeout {raw}")
      if t.value == 0 then throw (IO.userError "timeout must be positive")
      cfg := { cfg with timeout := some raw }
    | _, _ => throw (IO.userError s!"invalid option or number of values for {flag}")
  if (cfg.clients :: cfg.ms :: cfg.warmup :: cfg.rounds :: cfg.workers).contains 0 then
    throw (IO.userError "clients, ms, warmup, repeat and workers must be positive")
  if cfg.connections.any fun n => n != 0 && cfg.clients % n != 0 then
    throw (IO.userError "connections must be zero or divide clients evenly")
  return cfg

abbrev Child := IO.Process.Child { stdin := .piped, stdout := .piped }

def readLine (child : Child) : IO String := do
  let line := (← child.stdout.getLine).trimAscii.toString
  if line.isEmpty then throw (IO.userError "benchmark child exited early")
  return line

def request (child : Child) (msg : String) : IO String := do
  child.stdin.putStrLn msg
  child.stdin.flush
  readLine child

def network (child : Child) (cfg : Config) (count : Nat) : IO String := do
  let port ← number (← readLine child)
  let mut opened := #[]
  try
    for _ in [:count] do
      opened := opened.push (← Client.connect { address := Server.loopback port.toUInt16 })
    let sockets := opened
    let call : Call := fun i data => do
      let some conn := sockets[i % count]? | throw (IO.userError "missing connection")
      match ← Client.call conn echoMethod.path data { timeout := cfg.timeout } with
      | .ok (_, reply) => pure reply
      | .error status => throw (IO.userError s!"RPC failed {repr status.code} {status.messageD}")
    discard <| runLanes cfg.clients (.warmup cfg.warmup) call
    unless (← request child "start") == "ready" do throw (IO.userError "server not ready")
    let result ← runLanes cfg.clients (.measure cfg.ms) call
    let usage ← request child (toString result.samples.size)
    return s!"{result.csv},{usage}"
  finally
    for conn in opened do (Client.close conn).block

structure Trial where
  workers : Nat
  mode : String
  delay : Nat
  connections : Nat

/-- Independent watchdog. Avoid adding a grpc-timeout to untimed trials. -/
def monitor (child : Child) (stop : IO.Ref Bool) (ms : Nat) : IO Nat := do
  let untilMs := (← IO.monoMsNow) + ms + 30000
  let path := System.FilePath.mk s!"/proc/{child.pid}/task"
  let linux ← path.isDir
  let mut peak := 0
  while !(← stop.get) do
    if (← IO.monoMsNow) >= untilMs then
      child.kill
      throw (IO.userError "benchmark watchdog expired")
    if linux then
      try peak := max peak (← path.readDir).size catch _ => pure ()
    IO.sleep 20
  return peak

def trial (cfg : Config) (t : Trial) : IO String := do
  let stop ← IO.mkRef false
  let child ← IO.Process.spawn {
    cmd := (← IO.appPath).toString
    args := #["--child", t.mode, toString t.delay, toString t.connections,
              toString cfg.clients, toString cfg.ms]
    stdin := .piped, stdout := .piped
    env := #[("LEAN_NUM_THREADS", some (toString t.workers))]
  }
  let watcher ← IO.asTask (monitor child stop cfg.ms) .dedicated
  try
    let result ← if t.connections == 0 then readLine child else network child cfg t.connections
    let code ← child.wait
    unless code == 0 do throw (IO.userError s!"benchmark child exited with code {code}")
    stop.set true
    let peak ← IO.ofExcept (← IO.wait watcher)
    return result ++ "," ++ (if peak == 0 then "" else toString peak)
  catch e =>
    stop.set true
    let monitored ← IO.wait watcher
    if (← child.tryWait).isNone then
      child.kill
      discard <| child.wait
    if let .error err := monitored then throw err
    throw e

def run (cfg : Config) : IO Unit := do
  let mut cases := #[]
  for workers in cfg.workers do
    for mode in cfg.modes do
      for delay in (if mode == "direct" || mode == "ready" then [0] else cfg.delays) do
        for n in cfg.connections do
          cases := cases.push (Trial.mk workers mode delay n)
  sendLine ("trial,workers,mode,delay_ms,connections,clients,timeout,calls,rpc_s,p99_ms," ++
    "cpu_us_per_call,voluntary_switches_per_call,peak_threads")
  let mut gen := mkStdGen 0
  for round in [:cfg.rounds] do
    for i in [:cases.size] do
      let (j, next) := randNat gen i (cases.size - 1)
      gen := next
      cases := cases.swapIfInBounds i j
    for t in cases do
      let result ← trial cfg t
      let timeout := if t.connections == 0 then "" else cfg.timeout.getD ""
      sendLine s!"{round+1},{t.workers},{t.mode},{t.delay},{t.connections},{cfg.clients},{timeout},{result}"

end Handoff

open Handoff in
def main (args : List String) : IO Unit := do
  match args with
  | ["--child", mode, delay, connections, clients, ms] =>
    childMain mode (← number delay) (← number connections) (← number clients) (← number ms)
  | ["--help"] =>
    IO.println "bazel run //:unary_handoff_benchmark -- [options]
  --clients 32 --connections 1 4 --workers 32 --modes direct wait continuation cancellable --delay 1
  --ms 1000 --warmup 40 --repeat 1 [--timeout 10S]
Connections, workers, modes and delays accept lists. Delay and duration are in ms.
Connections must evenly divide clients. Use 0 for the transport-free control.
Warmup counts calls per network client. No RPC deadline is sent by default.
Modes include direct echo, ready (pre-resolved promise), wait (IO.wait),
any (IO.waitAny), targeted (condition variable), continuation (GrpcM.awaitPromise)
and cancellable (ctx.awaitPromise). Local cancellable uses a fresh untimed context."
  | _ => run (← parseArgs args)
