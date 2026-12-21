import Std.Async.TCP

import Grpc

open Grpc

def expect (condition : Bool) (message : String) : IO Unit := do
  unless condition do throw (IO.userError message)

partial def waitUntil (message : String) (remainingMs : Nat) (check : IO Bool) : IO Unit := do
  if ← check then
    pure ()
  else if remainingMs == 0 then
    throw (IO.userError message)
  else
    IO.sleep 1
    waitUntil message (remainingMs - 1) check

def ownedConnectionCount (server : Http2.Server.Server) : IO Nat := do
  match server.connectionTasks with
  | none => pure 0
  | some tasksMutex => tasksMutex.atomically do pure (← get).size

def activeConnectionCount (server : Http2.Server.Server) : IO Nat := do
  match server.activeConnections with
  | none => pure 0
  | some connectionsMutex => connectionsMutex.atomically do pure (← get).size

def receiveServerPreface (client : Std.Async.TCP.Socket.Client) : IO Unit := do
  match ← (client.recv? 1024).block with
  | some bytes =>
      expect (!bytes.isEmpty) "managed server emitted an empty HTTP/2 preface"
  | none =>
      throw (IO.userError "managed server closed before its HTTP/2 preface")

private def testOwnerConfig : IO Unit := do
  expect ((Grpc.Http2.Connection.initialState none).maxCallOwners == 200)
    "unlimited HTTP/2 streams must still have a finite owner bound"
  let initial := Grpc.Http2.Connection.initialState (some 3)
  expect (initial.maxCallOwners == 6) "owner bound did not scale with the stream setting"
  let rejected ← try
      discard <| Server.bind { address := Server.loopback 0, maxCallOwners := some 0 }
      pure false
    catch err => pure ((toString err).contains "maxCallOwners")
  expect rejected "zero call owner bound was not rejected"

/-- A failed observation must leave no selector on a live task, including
when another waiter is deliberately kept registered across every timeout. -/
private def testRetainedWaits : IO Unit := do
  let release ← IO.Promise.new
  let owner ← Grpc.Internal.RetainedTask.new release.result?
  let long ← (owner.waitUntil none).toIO
  try
    waitUntil "long-lived observation never registered" 2000 do
      return (← owner.registeredWaiters) == 1
    for _ in [:24] do
      let deadline ← Grpc.Internal.deadlineAfterMs (some 2)
      expect (!(← (owner.waitUntil deadline).block)) "unfinished owner reported completion"
      expect ((← owner.registeredWaiters) == 1) "bounded observations accumulated waiters"
    release.resolve ()
    expect (← long.block) "timed observations consumed the competing completion"
    expect ((← owner.registeredWaiters) == 0) "completed owner retained observers"
    expect (← (owner.waitUntil (some (← MonoInstantNs.now))).block)
      "completed owner needs a positive wait budget"
  finally release.resolve ()

/-- Force a notification between the subscription and the first negative
predicate result. Then reuse the same signal for several simultaneous waits. -/
private def testDrainChange : IO Unit := do
  let change ← Grpc.Internal.StateChange.new
  let ready ← IO.mkRef false
  let raced : IO Bool := do
    if ← ready.swap true then return true
    change.notify
    return false
  let observed ← (change.waitUntil raced none).toIO
  expect (← (Grpc.Internal.waitTaskWithin observed 2000).block)
    "drain lost a wake between subscribing and checking state"
  expect (← observed.block) "drain predicate never became ready"
  ready.set false
  let waiters ← (Array.range 16).mapM fun _ => (change.waitUntil ready.get none).toIO
  ready.set true
  change.notify
  for waiter in waiters do
    expect (← (Grpc.Internal.waitTaskWithin waiter 2000).block) "broadcast lost a drain waiter"
    expect (← waiter.block) "broadcast missed ready state"
  let noisy : IO Bool := do change.notify; return false
  let deadline ← Grpc.Internal.deadlineAfterMs (some 2)
  expect (!(← (change.waitUntil noisy deadline).block)) "changes extended the grace budget"

def main : IO Unit := do
  testRetainedWaits
  testDrainChange
  testOwnerConfig
  let connectionCount := 64
  let server ← Grpc.Server.serve Registry.empty
    { address := Grpc.Server.loopback 0, maxConcurrentStreams := some 3 }
  let serving ← (Grpc.Server.waitAsync server (some 2000)).toIO
  let mut clients := #[]
  for _ in [0:connectionCount] do
    let client ← Std.Async.TCP.Socket.Client.mk
    (client.connect server.localAddress).block
    clients := clients.push client

  waitUntil "accept loop did not publish every accepted connection owner" 2000 do
    pure ((← ownedConnectionCount server) == connectionCount)
  waitUntil "accepted connections were not registered before their tasks started" 2000 do
    pure ((← activeConnectionCount server) == connectionCount)

  if let some active := server.activeConnections then
    for connection in ← active.atomically get do
      expect ((← connection.stateMutex.atomically get).maxCallOwners == 6)
        "managed connection missed its configured default owner bound"

  let receiveTask ← IO.asTask do
    for client in clients do
      receiveServerPreface client
    pure (some ())
  let timeoutTask ← IO.asTask do
    IO.sleep 2000
    pure (none : Option Unit)
  match ← IO.waitAny [receiveTask, timeoutTask] with
  | .error err => throw err
  | .ok (some ()) => IO.cancel timeoutTask
  | .ok none =>
      IO.cancel receiveTask
      throw (IO.userError "retained connections did not emit their HTTP/2 prefaces")

  expect (!(← IO.hasFinished serving) && !(← Grpc.Server.isShutdown server))
    "a pre-shutdown wait ended or stopped the gRPC accept loop"
  let mut shutdownTasks := #[]
  for i in [0:32] do
    let task ← if i % 2 == 0 then (Grpc.Server.shutdownAsync server).toIO
      else IO.asTask (Grpc.Server.shutdown server)
    shutdownTasks := shutdownTasks.push task
  for task in shutdownTasks do
    match task.get with
    | .ok () => pure ()
    | .error err => throw err
  let waiters ← (Array.range 8).mapM fun _ => (Grpc.Server.waitAsync server (some 2000)).toIO
  Http2.Server.wait server (drainTimeoutMs := some 2000)
  for waiter in waiters.push serving do waiter.block
  if let some accept := server.acceptTask then
    expect ((← accept.registeredWaiters) == 0) "accept retained completed server waits"
  expect ((← ownedConnectionCount server) == 0)
    "server wait returned with retained connection task owners"
  expect ((← activeConnectionCount server) == 0)
    "server wait returned with active connections"

  for client in clients do
    try
      (client.shutdown).block
    catch _ =>
      pure ()
