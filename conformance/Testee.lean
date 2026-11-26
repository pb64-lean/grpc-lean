import ConformanceProto.conformance
import ConformanceProto.test_messages_proto3

/-!
Test program for the protobuf conformance runner. The runner writes
length-prefixed `ConformanceRequest` messages to standard input and reads
length-prefixed `ConformanceResponse` messages from standard output.
-/

open conformance

namespace Conformance

private def skipped (reason : String) : ConformanceResponse :=
  { result := some (.skipped reason) }

/-- Parses the payload as the requested message type and serializes it again.
Only binary input and output of the proto3 test message are implemented. -/
def respond (request : ConformanceRequest) : ConformanceResponse :=
  match request.payload with
  | none => { result := some (.runtime_error "request has no payload") }
  | some (.protobuf_payload bytes) =>
    if request.message_type == "conformance.FailureSet" then
      match FailureSet.encode {} with
      | .ok out => { result := some (.protobuf_payload out) }
      | .error err => { result := some (.serialize_error (toString err)) }
    else if request.message_type == "protobuf_test_messages.proto3.TestAllTypesProto3" then
      match protobuf_test_messages.proto3.TestAllTypesProto3.decode bytes with
      | .error err => { result := some (.parse_error (toString err)) }
      | .ok message =>
        if request.requested_output_format == WireFormat.PROTOBUF then
          match message.encode with
          | .ok out => { result := some (.protobuf_payload out) }
          | .error err => { result := some (.serialize_error (toString err)) }
        else
          skipped "only binary output is implemented"
    else
      skipped s!"message type {request.message_type} is not implemented"
  | some _ => skipped "only binary input is implemented"

/-- Reads exactly `count` bytes, or `none` at end of input. -/
private partial def readExact (input : IO.FS.Stream) (count : Nat)
    (acc : ByteArray := ByteArray.empty) : IO (Option ByteArray) := do
  if acc.size == count then
    return some acc
  let chunk ← input.read (USize.ofNat (count - acc.size))
  if chunk.isEmpty then
    return none
  readExact input count (acc ++ chunk)

private def decodeLength (bytes : ByteArray) : Nat :=
  bytes[0]!.toNat + bytes[1]!.toNat * 256 + bytes[2]!.toNat * 65536 + bytes[3]!.toNat * 16777216

private def encodeLength (length : Nat) : ByteArray :=
  ByteArray.mk #[UInt8.ofNat length, UInt8.ofNat (length / 256), UInt8.ofNat (length / 65536),
    UInt8.ofNat (length / 16777216)]

partial def serve (input output : IO.FS.Stream) : IO Unit := do
  let some header ← readExact input 4 | return
  let some body ← readExact input (decodeLength header)
    | throw (IO.userError "conformance request ended early")
  let response :=
    match ConformanceRequest.decode body with
    | .ok request => respond request
    | .error err => { result := some (.runtime_error s!"unreadable request: {err}") }
  let encoded ← match response.encode with
    | .ok bytes => pure bytes
    | .error err => throw (IO.userError s!"unencodable response: {err}")
  output.write (encodeLength encoded.size)
  output.write encoded
  output.flush
  serve input output

end Conformance

def main : IO Unit := do
  Conformance.serve (← IO.getStdin) (← IO.getStdout)
