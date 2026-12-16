import Zlib.Gzip
import Grpc

open Grpc

def expect (cond : Bool) (msg : String) : IO Unit := do
  if cond then pure () else throw (IO.userError msg)

partial def repeatByte (n : Nat) (byte : UInt8) (out : ByteArray := ByteArray.empty) : ByteArray :=
  if n == 0 then
    out
  else
    repeatByte (n - 1) byte (out.push byte)

private def compress (data : ByteArray) : IO ByteArray := do
  let some bytes := Zlib.Gzip.compress data
    | throw (IO.userError "gzip compression failed")
  return bytes

def roundTrip (label : String) (data : ByteArray) : IO Unit := do
  let compressed ← compress data
  expect (compressed.size >= 2) s!"{label}: compressed output too short"
  expect (compressed[0]! == 0x1f && compressed[1]! == 0x8b)
    s!"{label}: missing gzip magic bytes"
  match Zlib.Gzip.decompress compressed (UInt32.ofNat (data.size + 16)) with
  | some restored => expect (restored == data) s!"{label}: round-trip mismatch"
  | none => throw (IO.userError s!"{label}: decompress returned none")

def main : IO Unit := do
  -- Round trips across sizes.
  roundTrip "empty" ByteArray.empty
  roundTrip "one byte" (ByteArray.empty.push 0x42)
  let oneMiB := repeatByte 1048576 0x61
  roundTrip "1MiB repetitive" oneMiB

  -- Repetitive data should actually compress.
  let compressed ← compress oneMiB
  expect (compressed.size < 1048576 / 100)
    "1MiB of 'a' should compress well"

  let a ← compress "A".toUTF8
  let b ← compress "B".toUTF8
  let empty ← compress .empty
  expect (Zlib.Gzip.decompress (a ++ b) 2 == some "AB".toUTF8)
    "concatenated gzip members must all be decoded"
  expect (Zlib.Gzip.decompress (a ++ b) 1 |>.isNone)
    "inflation limit applies across members"
  expect (Zlib.Gzip.decompress (a ++ empty) 1 == some "A".toUTF8 &&
          Zlib.Gzip.decompress empty 0 == some ByteArray.empty)
    "an exact fit must allow empty members"
  expect (Zlib.Gzip.decompress (a ++ "garbage".toUTF8) 32 |>.isNone)
    "reject non-member suffix"
  expect (Zlib.Gzip.decompress (a ++ b.extract 0 (b.size - 1)) 32 |>.isNone)
    "reject truncated second member"
  expect (Zlib.Gzip.compress oneMiB 1 |>.isNone)
    "a failed deflate must not produce a successful empty or partial result"

  -- Corrupt input is rejected.
  expect (Zlib.Gzip.decompress (ByteArray.mk #[0xde, 0xad, 0xbe, 0xef]) 4096 |>.isNone)
    "corrupt input should decompress to none"
  let truncated := compressed.extract 0 10
  expect (Zlib.Gzip.decompress truncated 4194304 |>.isNone)
    "truncated input should decompress to none"

  -- Decompression-bomb guard: 1MiB of zeros capped at 1000 bytes.
  let zeros := repeatByte 1048576 0
  expect (Zlib.Gzip.decompress (← compress zeros) 1000 |>.isNone)
    "maxLen guard should reject oversized inflation"
  expect (Zlib.Gzip.decompress (← compress zeros) 1048576 |>.isSome)
    "exact maxLen should be accepted"

  -- gRPC framing integration: compressed message round-trip.
  let payload := repeatByte 4096 0x7a
  let framed ← compress payload
  let message : Message := { compressed := .compressed, data := framed }
  match Message.decompress true 4194304 message with
  | .ok restored =>
      expect (restored.data == payload && restored.compressed == .identity)
        "Message.decompress should inflate gzip messages"
  | .error status => throw (IO.userError status.messageD)

  -- Compressed flag without gzip encoding must be INTERNAL.
  match Message.decompress false 4194304 message with
  | .ok _ => throw (IO.userError "compressed flag without encoding should reject")
  | .error status =>
      expect (status.code == Code.internal)
        "compressed flag without encoding should be INTERNAL"

  -- decompressBody rewrites bodies to identity framing.
  let encoded ← match Message.encode message with
    | .ok bytes => pure bytes
    | .error status => throw (IO.userError status.messageD)
  let body ← match Message.decompressBody true none encoded with
    | .ok body => pure body
    | .error status => throw (IO.userError status.messageD)
  match Message.decodeAll body with
  | .ok messages =>
      expect (messages.size == 1 && messages[0]!.data == payload
        && messages[0]!.compressed == .identity)
        "decompressBody should produce identity-framed messages"
  | .error status => throw (IO.userError status.messageD)

  -- gzipped applies the 1 KiB threshold.
  expect ((Message.gzipped (repeatByte 16 0x01)).compressed == .identity)
    "small messages should stay identity"
  expect ((Message.gzipped payload).compressed == .compressed)
    "large messages should be gzip-compressed"

  -- Force the production output budget to run out on incompressible data.
  let mut seed : UInt32 := 7
  let mut random := ByteArray.empty
  for _ in [:4096] do
    seed := seed * 1664525 + 1013904223
    random := random.push (seed >>> 24).toUInt8
  expect (Zlib.Gzip.compress random 4095 |>.isNone) "fixture unexpectedly compressed"
  let fallback := Message.gzipped random
  expect (fallback.compressed == .identity && fallback.data == random)
    "compression failure must preserve the entire identity payload"

  -- _root_.Http2.Header helpers.
  expect (Headers.acceptedEncodings == "identity,gzip")
    "server should advertise identity,gzip"
  expect (Headers.clientAcceptsGzip
      (_root_.Http2.Headers.empty.insert "grpc-accept-encoding" "identity, gzip"))
    "client accept-encoding list containing gzip should be detected"
  expect (!Headers.clientAcceptsGzip
      (_root_.Http2.Headers.empty.insert "grpc-accept-encoding" "identity"))
    "identity-only accept-encoding should not enable gzip"

  -- The executable fast path and fused fallback must return exactly the same
  -- result as the former split/trim/list parser.  The first canonical
  -- value exercises the shortcut; the rest cover fallback boundaries.
  let acceptEncodingValues : Array String := #[
    "identity,gzip",
    "",
    ",",
    ",,",
    "gzip",
    "identity",
    "identity, gzip",
    " gzip ",
    "\tgzip\r\n",
    "GZIP",
    "gzip;q=1",
    "br,gzip,identity",
    "identity,,gzip,",
    "identity，gzip",
    "café,gzip",
    "br,deflate,zstd,snappy,identity,gzip"
  ]
  for value in acceptEncodingValues do
    let reference :=
      Headers.TestSupport.valueAcceptsGzipReferenceForBenchmark value
    let candidate :=
      Headers.TestSupport.valueAcceptsGzipCandidateForBenchmark value
    expect (candidate == reference)
      s!"accept-encoding candidate differs from reference for {repr value}"
    expect (Headers.valueAcceptsGzip value == reference)
      s!"compiled accept-encoding parser differs from reference for {repr value}"

  IO.println "zlib gzip tests passed"
