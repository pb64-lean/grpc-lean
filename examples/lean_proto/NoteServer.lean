import Grpc
import LeanProtoExample.note

namespace LeanProtoExampleServer

def service : _root_.lean.example.proto.NoteService := {
  handleEcho := fun _ note => do
    pure { note with title := note.title ++ " echoed" }
  handleSlow := fun ctx note => do
    ctx.sleep 20
    pure { note with title := note.title ++ " slow" }
  handleFail := fun _ _note => do
    throw (Grpc.Status.invalidArgument "invalid note from generated service")
  handleMeta := fun _ metaValue => do
    pure { metaValue with owner := metaValue.owner ++ " echoed" }
  handleList := fun _ note => do
    Grpc.MessageStream.ofArray #[
      { note with title := note.title ++ " one" },
      { note with title := note.title ++ " two" }
    ]
  handleCollect := fun _ noteStream => do
    let notes ← noteStream.collect
    let title := String.intercalate "," (notes.toList.map (fun note => note.title))
    let priority := notes.foldl (fun total note => total + note.priority) (0 : Int32)
    pure {
      title := title ++ " collected",
      priority := priority,
      tags := #["client-streaming"],
      counts := {},
      memo := none,
      color := .BLUE,
      details := none,
      «meta» := "collected"
    }
  handleChat := fun _ noteStream => do
    pure (noteStream.mapM fun note => pure { note with title := note.title ++ " chat" })
}

def registry : Except Grpc.DuplicateMethod Grpc.Registry := do
  let registry ← _root_.lean.example.proto.NoteService.register Grpc.Registry.empty service
  Grpc.Services.Reflection.registerWith
    { files := _root_.lean.example.proto.NoteService.fileDescriptors } registry

def portFromArgs (args : List String) : UInt16 :=
  match args with
  | port :: _ => UInt16.ofNat (port.toNat?.getD 50051)
  | [] => 50051

/-- Optional TLS identity taken from the command line: `<port> --tls <cert.der>
<key.raw>`. The key is the raw 32-byte Ed25519 private scalar matching the leaf
certificate; both are public test fixtures. -/
def tlsPathsFromArgs (args : List String) : Option (String × String) :=
  match args with
  | _ :: "--tls" :: certPath :: keyPath :: _ => some (certPath, keyPath)
  | _ => none

end LeanProtoExampleServer

def main (args : List String) : IO Unit := do
  let registry ← IO.ofExcept LeanProtoExampleServer.registry
  let port := LeanProtoExampleServer.portFromArgs args
  match LeanProtoExampleServer.tlsPathsFromArgs args with
  | none =>
      let server ← Grpc.Server.serve registry {
        address := Grpc.Server.loopback port
      }
      IO.println s!"Lean gRPC h2c server listening on {server.localAddress}"
      (← IO.getStdout).flush
      Grpc.Server.wait server
  | some (certPath, keyPath) =>
      let certDer ← IO.FS.readBinFile certPath
      let signingKey ← IO.FS.readBinFile keyPath
      let server ← Grpc.Server.serveTls registry
        { certificateChain := #[certDer], signingKey := signingKey }
        { address := Grpc.Server.loopback port }
      IO.println s!"Lean gRPC TLS server listening on {server.localAddress}"
      (← IO.getStdout).flush
      Grpc.Server.wait server
