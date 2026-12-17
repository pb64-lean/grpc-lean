module

import Binary.Hex
import ConformanceProto.struct
import ConformanceProto.test_messages_proto3

/-!
Kernel reduction and byte-level checks for the generated types used by the
conformance runner, including cases where semantic equality masks data loss.
-/

open Protobuf.Encoding protobuf_test_messages.proto3 google.protobuf

-- Ordinary imports must expose the enum definitions to downstream proofs.
section
open TestAllTypesProto3

example : NestedEnum.«Default.Value» = .FOO := rfl
example : NestedEnum.toInt32 .NEG = -1 := rfl
example : NestedEnum.fromInt32 (-1) = .NEG := rfl
example : NestedEnum.isKnown .NEG = true := rfl

-- Aliases encode alike, but decoding selects the first declaration.
example : AliasedEnum.toInt32 .ALIAS_BAZ = 2 := rfl
example : AliasedEnum.toInt32 .MOO = 2 := rfl
example : AliasedEnum.fromInt32 2 = .ALIAS_BAZ := rfl
example : AliasedEnum.isKnown .MOO = true := rfl

example : NestedEnum.fromInt32 42 = .«Unknown.Value» 42 := rfl
example (raw : Int32) : NestedEnum.toInt32 (.«Unknown.Value» raw) = raw := rfl
example (raw : Int32) : NestedEnum.isKnown (.«Unknown.Value» raw) = false := rfl
end

private def check (ok : Bool) (label : String) : IO Unit := do
  unless ok do throw (IO.userError label)

private def unwrap {α} (result : Except ProtoError α) : IO α := do
  match result with
  | .ok value => return value
  | .error err => throw (IO.userError err.toString)

private def checkWire (label : String) (input expected : ByteArray) : IO TestAllTypesProto3 := do
  let value ← unwrap (TestAllTypesProto3.decode input)
  check ((← unwrap value.encode) == expected) s!"{label} changed wire bytes"
  return value

private def testWire : IO Unit := do
  let zero ← checkWire "nested explicit zero" hex!"92010208019201020800" hex!"920100"
  check (zero.optional_nested_message.map (·.a) == some 0) "lost nested presence or explicit zero"
  let group ← checkWire "unknown group" hex!"930108019401" hex!"930108019401"
  check (group.optional_nested_message.isNone && group.«Unknown.Fields».contains 18)
    "a group was interpreted as a length-delimited message"
  let f ← checkWire "float negative zero" hex!"5d00000080" hex!"5d00000080"
  check (f.has_optional_float && f.optional_float.toBits == 0x80000000) "lost Float32 sign bit"
  let d ← checkWire "double negative zero" hex!"610000000000000080" hex!"610000000000000080"
  check (d.has_optional_double && d.optional_double.toBits == 0x8000000000000000) "lost Float sign bit"
  let pos ← checkWire "positive zeros" hex!"5d00000000610000000000000000" ByteArray.empty
  check (!pos.has_optional_float && !pos.has_optional_double) "positive zero should remain implicit"

  -- Same-case oneof values merge. An intervening different case resets the
  -- previous message, even if the last member has an empty body.
  let _ ← checkWire "oneof explicit zero" hex!"82070208018207020800" hex!"820700"
  let _ ← checkWire "oneof replacement" hex!"8207020801f80602820700" hex!"820700"
  -- A map entry may repeat its value and contain a wrong-wire record.
  let map ← checkWire "map explicit zero" hex!"ba040d0a016b12020801100212020800" hex!"ba04050a016b1200"
  check ((map.map_string_nested_message.get? "k").map (·.a) == some 0) "map value merge lost zero"

private def embed (field : Nat) (bytes : ByteArray) : ByteArray :=
  Binary.Put.run (Binary.put (Message.set Message.empty field (.LEN bytes)))

/-- A one-byte unknown LEN at the leaf must still refer to the full input.
Copying any enclosing payload would rebase the marker and lose the suffix. -/
private def checkMarker (input : ByteArray) (marker : Option (Array ProtoVal)) : IO Unit := do
  let some #[.LEN slice] := marker | throw (IO.userError "missing leaf marker")
  check (slice.byteArray == input && slice.start == input.size - 3 && slice.stop == input.size - 2 &&
    slice.toByteArray == hex!"a5") "nested LEN lost its original buffer or absolute bounds"
  let plan ← unwrap (Direct.Plan.ofValue 1 (.LEN slice))
  check (plan.run == hex!"0a01a5") "direct encoding included bytes outside the slice"

private def testSliceBounds : IO Unit := do
  let input := embed 27 (embed 501 hex!"a5") ++ hex!"0801"
  let msg ← unwrap (TestAllTypesProto3.decode input)
  checkMarker input (msg.recursive_messageD.«Unknown.Fields».get? 501)
  check (msg.optional_int32 == 1 && msg.recursive_messageD.optional_int32 == 0)
    "the parent field leaked into its child"
  -- Each child ends one byte short. A sibling follows in the same buffer.
  for part in [hex!"0880", hex!"3d010203", hex!"4101020304050607", hex!"7201", hex!"920101"] do
    let bytes := embed 27 part ++ hex!"0801"
    check (TestAllTypesProto3.decode bytes matches .error .truncated)
      "varint, fixed-width or LEN read crossed the enclosing message boundary"
  check (Value.decode hex!"32010a2001" matches .error .truncated)
    "a oneof message read its sibling as a length"
  check (TestAllTypesProto3.decode (embed 37 hex!"010203" ++ hex!"0801") matches .error .truncated)
    "packed fixed32 read across its LEN boundary"

private def testRecursiveMerge : IO Unit := do
  let child : TestAllTypesProto3.NestedMessage :=
    { a := 42, corecursive := some { optional_int32 := 7, optional_uint32 := 8 } }
  let left : TestAllTypesProto3 := {
    optional_bool := true, optional_string := "old", optional_bytes := hex!"01"
    optional_double := 1, optional_nested_enum := .BAR, optional_nested_message := some child
    oneof_field := some (.oneof_nested_message child)
    repeated_int32 := #[1, 2], map_string_string := .ofList [("keep", "a"), ("replace", "b")] }
  let right : TestAllTypesProto3 :=
    { repeated_int32 := #[3], map_string_string := .ofList [("replace", "c")] }
  -- Reset implicit scalars and the grandchild's int32, omitting the child's
  -- own scalar and the grandchild's uint32 in both the ordinary and oneof cases.
  let resets := hex!"6800 7200 7a00 a80100 610000000000000000 92010412020800 82070412020800"
  let bytes := embed 27 (← unwrap left.encode) ++ embed 27 (resets ++ (← unwrap right.encode))
  let some merged := (← unwrap (TestAllTypesProto3.decode bytes)).recursive_message
    | throw (IO.userError "missing recursive_message")
  check (!merged.optional_bool && merged.optional_string.isEmpty && merged.optional_bytes.isEmpty &&
    merged.optional_nested_enum == .FOO && merged.optional_double.toBits == 0) "implicit scalar merge"
  check (merged.repeated_int32 == #[1, 2, 3] && merged.map_string_string.get? "keep" == some "a" &&
    merged.map_string_string.get? "replace" == some "c") "repeated and map field merge"
  for nested in [merged.optional_nested_messageD, merged.oneof_nested_message] do
    check (nested.a == 42 && nested.corecursiveD.optional_int32 == 0 &&
      nested.corecursiveD.optional_uint32 == 8) "recursive presence merge"
  let split := embed 27 hex!"08" ++ embed 27 hex!"01"
  check (TestAllTypesProto3.decode split matches .error .truncated) "a truncated part crossed a message boundary"

/-- Count allocations on this thread to catch repeated decoding independently
of machine speed or load. Each level adds a list_value and its one child. -/
private def decodeCost (depth : Nat) : IO Nat := do
  let mut bytes := hex!"2001 3a01a5" -- bool_value = true and an unknown LEN marker
  for _ in [:depth] do
    bytes := embed 6 (embed 1 bytes)
  bytes := bytes ++ hex!"4001" -- sibling outside every nested message
  let start ← IO.getNumHeartbeats
  let value ← unwrap (Value.decode bytes)
  let cost := (← IO.getNumHeartbeats) - start
  let mut cursor := value
  for _ in [:depth] do
    let some (.list_value list) := cursor.kind | throw (IO.userError "missing list_value")
    check (list.values.size == 1) "expected one child in each list_value"
    cursor := list.values[0]!
  let some (.bool_value true) := cursor.kind | throw (IO.userError "missing nested leaf")
  checkMarker bytes (cursor.«Unknown.Fields».get? 7)
  check ((← unwrap value.encode) == bytes) "nested Value changed wire bytes"
  return cost

public def main : IO Unit := do
  testWire
  testSliceBounds
  testRecursiveMerge
  let base ← decodeCost 16
  check (base > 0) "heartbeat counter did not measure decoding"
  for depth in List.range' 17 16 ++ [64, 128] do
    let cost ← decodeCost depth
    IO.println s!"Value depth {depth}, {cost} heartbeats (depth 16 used {base})"
    check (cost * 16 <= base * (depth + 4)) s!"excessive decode work at depth {depth}"
