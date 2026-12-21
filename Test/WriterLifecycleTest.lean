module

import Grpc
import all Grpc.Http2.Server

open Std.Async

private def check (condition : Bool) (message : String) : IO Unit :=
  unless condition do throw (IO.userError message)

private def failed (ack : IO.Promise (Except IO.Error Unit)) : IO Unit := do
  check (← IO.hasFinished ack.result?) "gRPC writer acknowledgement stranded"
  match ack.result?.get with
  | some (.error _) => pure ()
  | _ => throw (IO.userError "failed gRPC write acknowledged as success")

private partial def drainPeer (peer : TCP.Socket.Client) : Async Unit := do
  match ← peer.recv? 65536 with
  | none => pure ()
  | some _ => drainPeer peer

private def finishFixture (connection : Grpc.Client.Connection)
    (peer : TCP.Socket.Client) : IO Unit := do
  -- Bounded close may leave the intentionally stalled native send pending.
  -- Reading through FIN releases it before the test process exits.
  let draining ← Async.toIO (drainPeer peer)
  for _ in [:5000] do
    if (← IO.hasFinished draining) && (← Grpc.Client.backgroundTasksFinished connection) then break
    IO.sleep 1
  unless ← IO.hasFinished draining do
    IO.cancel draining
    throw (IO.userError "gRPC fixture peer did not reach EOF")
  (Async.ofAsyncTask draining).block
  check (← Grpc.Client.backgroundTasksFinished connection) "gRPC fixture retained background tasks"

private def actualClient (overflow : Bool) : IO Unit := do
  let listener ← TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 1
  let accepted ← Async.toIO listener.accept
  let connection ← Grpc.Client.connect {
    address := ← listener.getSockName
    writerLimits := { maxBytes := 32 * 1024 * 1024, maxItems := 2 } }
  let peer ← (Async.ofAsyncTask accepted).block
  let some preface ← (peer.recv? 4096).block | throw (IO.userError "gRPC preface missing")
  check (!preface.isEmpty) "empty gRPC preface"
  let .ok first ← Grpc.Client.TestSupport.enqueueAcknowledged connection
      ⟨Array.replicate (16 * 1024 * 1024) 42⟩ | throw (IO.userError "first gRPC write")
  let some _ ← (peer.recv? 1).block | throw (IO.userError "gRPC writer never sent")
  check (!(← IO.hasFinished first.result?)) "fixture did not stall native writer"
  let .ok second ← Grpc.Client.TestSupport.enqueueAcknowledged connection ⟨#[7]⟩
    | throw (IO.userError "second gRPC write")
  check ((← connection.writerBudget.snapshot).items == 2) "gRPC writer must charge in-flight item"
  if overflow then
    check (!(← Grpc.Client.TestSupport.enqueueAcknowledged connection ⟨#[8]⟩).isOk) "gRPC item overflow accepted"
  else (Grpc.Client.close connection).block
  failed first
  failed second
  check ((← Grpc.Client.TestSupport.pendingAcknowledgements connection) == 0) "gRPC completion registry retained tickets"
  let stats ← connection.writerBudget.snapshot
  check (stats.peakItems == 2 && stats.peakBytes ≤ 32 * 1024 * 1024) "gRPC writer exceeded limits"
  (Grpc.Client.close connection).block
  finishFixture connection peer
  try peer.shutdown.block catch _ => pure ()

/-- Failure before either background task is released must roll back
through the cooperative close path and deliver EOF to the accepted peer. -/
private def testOpeningRollback : IO Unit := do
  let listener ← TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 1
  let accepted ← Async.toIO listener.accept
  let opening ← Async.toIO <| Grpc.Client.connectAsync {
    address := ← listener.getSockName, writerLimits := { maxBytes := 1 } }
  let peer ← accepted.block
  check (← (Grpc.Internal.waitTaskWithin opening 2000).block) "preface rollback stalled"
  let .error err := opening.get | throw (IO.userError "preface exceeded writer capacity")
  check ((toString err).contains "capacity exceeded") "rollback lost admission error"
  let eof ← (peer.recv? 64).toIO
  check (← (Grpc.Internal.waitTaskWithin eof 2000).block) "rollback left peer waiting for EOF"
  check (← eof.block).isNone "rollback emitted a partial preface"
  try peer.shutdown.block catch _ => pure ()

/-- Exercise a channel closing after admission is still possible in the
budget. The just-registered acknowledgement and charge both need rollback. -/
private def testClosedAdmission : IO Unit := do
  let listener ← TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 1
  let accepted ← Async.toIO listener.accept
  let connection ← (Grpc.Client.connectAsync { address := ← listener.getSockName }).block
  let peer ← accepted.block
  try
    let some _ ← (peer.recv? 4096).block | throw (IO.userError "preface missing")
    discard <| connection.outbound.close.toBaseIO
    let .error err ← Grpc.Client.TestSupport.enqueueAcknowledged connection ⟨#[1]⟩
      | throw (IO.userError "admission to closed writer succeeded")
    check (err.messageD.contains "writer is closed") "unexpected channel close error"
    check ((← Grpc.Client.TestSupport.pendingAcknowledgements connection) == 0)
      "closed channel retained an acknowledgement"
    (Grpc.Client.close connection).block
    let stats ← connection.writerBudget.snapshot
    check (stats.items == 0 && stats.bytes == 0) "closed admission leaked writer budget"
  finally
    (Grpc.Client.close connection).block
    try peer.shutdown.block catch _ => pure ()

private def readWithin (task : AsyncTask Grpc.Http2.Server.ConnectionEvent) :
    IO Grpc.Http2.Server.ConnectionEvent := do
  check (← (Grpc.Internal.waitTaskWithin task 2000).block) "server reader stalled"
  task.block

/-- A stop that beats readability must retire the registration without
consuming bytes. Reuse the socket to detect abandoned or overlapping reads. -/
private def testServerRead : IO Unit := do
  let listener ← TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 1
  let accepted ← Async.toIO listener.accept
  let peer ← TCP.Socket.Client.mk
  (peer.connect (← listener.getSockName)).block
  let client ← accepted.block
  let read := fun token => (Grpc.Http2.Server.nextConnectionEvent { readSize := 1 } client token).toIO
  try
    let stop ← Std.CancellationToken.new
    let idle ← read stop
    discard <| Http2.CancellationToken.cancel stop
    let .stop ← readWithin idle | throw (IO.userError "idle stop lost")
    for i in [:16] do
      let token ← Std.CancellationToken.new
      let task ← read token
      let byte := ByteArray.mk #[i.toUInt8]
      let sending ← (peer.send byte).toIO
      discard <| Http2.CancellationToken.cancel token
      sending.block
      let event ← readWithin task
      let received ← match event with
        | .received data => pure data
        | .stop => do
          let .received data ← readWithin (← read (← Std.CancellationToken.new))
            | throw (IO.userError "old stop reached the next read")
          pure data
      check (received == some byte) "read/stop race lost or reordered data"
    let token ← Std.CancellationToken.new
    let eof ← read token
    peer.shutdown.block
    let .received none ← readWithin eof | throw (IO.userError "reader lost EOF")
    check (← token.state.atomically do return (← get).consumers.isEmpty)
      "finished reader left a cancellation observer"
  finally
    try client.shutdown.block catch _ => pure ()
    try peer.shutdown.block catch _ => pure ()

/-- Preload enough distinct buffers for two full vectored sends and a
tail. Closing admission must drain every byte in FIFO order and return
each individual reservation. -/
private def testServerBatch : IO Unit := do
  let listener ← TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 1
  let accepted ← Async.toIO listener.accept
  let peer ← TCP.Socket.Client.mk
  (peer.connect (← listener.getSockName)).block
  let client ← accepted.block
  try
    let outbound ← Std.CloseableChannel.new
    let budget ← Http2.WriterBudget.create { maxItems := 33 }
    let mut expected := ByteArray.empty
    for i in [:33] do
      let bytes := ByteArray.mk (Array.replicate (i + 1) i.toUInt8)
      check (← budget.reserve bytes.size) "batch fixture exceeded budget"
      check (← outbound.trySend bytes) "batch fixture rejected write"
      expected := expected ++ bytes
    budget.close
    discard <| outbound.close.toBaseIO
    (Grpc.Http2.Server.socketWriterLoop client outbound budget (fun e => throw e)).block
    client.shutdown.block
    let mut actual := ByteArray.empty
    while true do
      let some bytes ← (peer.recv? 4096).block | break
      actual := actual ++ bytes
    check (actual == expected) "server batch changed FIFO byte order"
    let stats ← budget.snapshot
    check (stats.peakItems == 33 && stats.peakBytes == expected.size &&
      stats.items == 0 && stats.bytes == 0) "server batch lost a writer reservation"
  finally
    try peer.shutdown.block catch _ => pure ()

/-- On one worker, a pending bind for each previous write forces a long
queue of forwarding tasks when the writer closes. Compare against a short
chain on the same FIFO so the check does not depend on clock speed or RSS. -/
private def testWriterRetirement : IO Unit := do
  let listener ← TCP.Socket.Server.mk
  listener.bind (Grpc.Server.loopback 0)
  listener.listen 1
  let accepted ← Async.toIO listener.accept
  let peer ← TCP.Socket.Client.mk
  (peer.connect (← listener.getSockName)).block
  let client ← accepted.block
  client.noDelay
  let outbound ← Std.CloseableChannel.new
  let budget ← Http2.WriterBudget.create {}
  let writer ← (Grpc.Http2.Server.socketWriterLoop client outbound budget (fun e => throw e)).toIO
  try
    -- Wait for each byte before submitting another so no two sends batch.
    for i in [:128] do
      let bytes := ByteArray.mk #[i.toUInt8]
      check (← budget.reserve 1) "writer reservation failed"
      check (← outbound.trySend bytes) "writer closed early"
      check ((← (peer.recv? 1).block) == some bytes) "writer lost or reordered a byte"
    for _ in [:2000] do
      if (← budget.snapshot).items == 0 then break
      IO.sleep 1
    check ((← budget.snapshot).items == 0) "writer never settled its last send"
    let start ← IO.Promise.new (α := Unit)
    let mut fence ← BaseIO.mapTask (fun _ => pure ()) start.result?
    for _ in [:32] do
      fence ← BaseIO.mapTask (fun _ => pure ()) fence
    let retired ← BaseIO.mapTask (fun _ => IO.hasFinished writer) fence
    -- Publish both from the sole worker before either can make progress.
    let close ← BaseIO.asTask do
      discard <| outbound.close.toBaseIO
      start.resolve ()
    discard <| IO.wait close
    check (← IO.wait retired) "writer retained a task chain across completed writes"
    writer.block
  finally
    discard <| outbound.close.toBaseIO
    try client.shutdown.block catch _ => pure ()
    try peer.shutdown.block catch _ => pure ()

public def main (args : List String) : IO Unit := do
  if args == ["--retirement"] then return ← testWriterRetirement
  let result ← IO.Process.output {
    cmd := (← IO.appPath).toString
    args := #["--retirement"]
    env := #[("LEAN_NUM_THREADS", some "1")] }
  unless result.exitCode == 0 do
    throw (IO.userError s!"writer retirement child failed ({result.exitCode}) {result.stderr}{result.stdout}")
  testServerRead
  testServerBatch
  testOpeningRollback
  testClosedAdmission
  for limits in #[({ maxBytes := 0 } : _root_.Http2.WriterLimits), { maxItems := 0 }] do
    let rejected ← try discard <| Grpc.Client.connect { writerLimits := limits }; pure false
      catch error => pure ((toString error).contains "writer bounds must be positive")
    check rejected "gRPC client invalid writer limits reached network"
    let rejected ← try discard <| Grpc.Server.serve Grpc.Registry.empty { writerLimits := limits }; pure false
      catch error => pure ((toString error).contains "writer bounds must be positive")
    check rejected "gRPC server invalid writer limits reached listener"
  actualClient true
  actualClient false
  IO.println "gRPC real writer saturation and acknowledgement tests passed"
