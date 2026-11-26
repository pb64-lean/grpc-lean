import Protobuf.Encoding
import DirectEncodeProto.direct_encode

/-!
The direct encoder must produce exactly the bytes, and the errors, of the
generic path that first builds a wire message. Each case compares
`T.encode` with serializing `T.toMessageWithOptions`. The types come from
`Test/direct_encode.proto`.
-/

open Protobuf Encoding

namespace direct_encode

def ofExcept {α} (result : Except ProtoError α) : IO α := do
  match result with
  | .ok value => pure value
  | .error err => throw (IO.userError err.toString)

def ensure (condition : Bool) (context : String) : IO Unit := do
  unless condition do
    throw (IO.userError context)

def assertEq [BEq α] (actual expected : α) (context : String) : IO Unit :=
  ensure (actual == expected) context

def assertSameOutcome (legacy direct : Except ProtoError ByteArray)
    (context : String) : IO Unit := do
  match legacy, direct with
  | .ok legacyBytes, .ok directBytes =>
      assertEq directBytes legacyBytes s!"{context}: bytes differ"
  | .error legacyError, .error directError =>
      assertEq directError.toString legacyError.toString s!"{context}: errors differ"
  | .ok _, .error directError =>
      throw (IO.userError s!"{context}: direct failed unexpectedly: {directError}")
  | .error legacyError, .ok _ =>
      throw (IO.userError s!"{context}: direct accepted legacy error: {legacyError}")

def legacyEncodeWithOptions {α}
    (toMessageWithOptions : EncodeOptions → α → Except ProtoError Message)
    (options : EncodeOptions) (value : α) : Except ProtoError ByteArray := do
  return Binary.Put.run (Binary.put (← toMessageWithOptions options value))

def assertGenerated (legacy adopted : Except ProtoError ByteArray)
    (context : String) : IO Unit := do
  assertSameOutcome legacy adopted s!"{context}: generated encode"

def widgetCorpus : Array Widget :=
  #[ default
   , { id := 1, name := "a", sku := "s", description := "d", quantity := 1,
       owner_id := 2 }
   , { id := 127, name := "café", sku := "sku-128", description := "雪と🚀",
       quantity := 127, owner_id := 128 }
   , { id := 128, name := String.ofList (List.replicate 128 'n'), sku := "sku-16384",
       description := String.ofList (List.replicate 300 'x'), quantity := 16384,
       owner_id := 16384 }
   , { id := 18446744073709551615, name := "maximum", sku := "all-ones",
       description := "boundary varints", quantity := 4294967295,
       owner_id := 18446744073709551615 }
   ]

def richUnknownFields : Std.HashMap Nat (Array ProtoVal) :=
  let grouped := Message.set Message.empty 1 (.VARINT 9)
  ((((Std.HashMap.emptyWithCapacity 4).insert 100 #[.VARINT 3, .LEN "raw".toUTF8]).insert
      88 #[.I32 (0x01020304 : UInt32).toBitVec]).insert
    87 #[.I64 (0x0102030405060708 : UInt64).toBitVec]).insert 99 #[.GROUPED grouped]

def testWidgetCorpus : IO Unit := do
  for widget in widgetCorpus do
    assertGenerated
      (legacyEncodeWithOptions Widget.toMessageWithOptions EncodeOptions.default widget)
      (Widget.encode widget)
      s!"widget id={widget.id}"
    assertGenerated
      (legacyEncodeWithOptions Widget.toMessageWithOptions
        EncodeOptions.withDeterministic widget)
      (Widget.encodeWithOptions EncodeOptions.withDeterministic widget)
      s!"deterministic widget id={widget.id}"
    let plan ← ofExcept (Widget.«_pb$directPlanWithOptions»
      EncodeOptions.default widget)
    let bytes ← ofExcept (Widget.encode widget)
    assertEq plan.size bytes.size s!"widget plan size id={widget.id}"
    let decoded ← ofExcept (Widget.decode bytes)
    let roundtrip ← ofExcept (Widget.encode decoded)
    assertEq roundtrip bytes s!"widget round-trip id={widget.id}"

def testNestedLists : IO Unit := do
  let lists : Array ListWidgetsResponse :=
    #[ default
     , { widgets := widgetCorpus }
     , { widgets := Array.range 55 |>.map fun i =>
          { id := UInt64.ofNat (i + 1), name := s!"widget-{i}", sku := s!"sku-{i}",
            description := s!"description-{i}-🚀", quantity := UInt32.ofNat (i * 3),
            owner_id := UInt64.ofNat (1000 + i) } }
     ]
  for list in lists do
    assertGenerated
      (legacyEncodeWithOptions ListWidgetsResponse.toMessageWithOptions
        EncodeOptions.default list)
      (ListWidgetsResponse.encode list) s!"list size={list.widgets.size}"
    let plan ← ofExcept (ListWidgetsResponse.«_pb$directPlanWithOptions»
      EncodeOptions.default list)
    let bytes ← ofExcept (ListWidgetsResponse.encode list)
    assertEq plan.size bytes.size s!"list plan size={list.widgets.size}"
    let decoded ← ofExcept (ListWidgetsResponse.decode bytes)
    assertEq decoded.widgets.size list.widgets.size
      s!"list round-trip count={list.widgets.size}"

def testSingularMessages : IO Unit := do
  let absent : WidgetResponse := default
  assertGenerated
    (legacyEncodeWithOptions WidgetResponse.toMessageWithOptions
      EncodeOptions.default absent)
    (WidgetResponse.encode absent)
    "absent singular message"
  let absentBytes ← ofExcept (WidgetResponse.encode absent)
  assertEq absentBytes ByteArray.empty "absent singular message must be omitted"

  -- Presence is distinct from the child's default value: an explicitly
  -- present empty child is a zero-length LEN field, not an omitted field.
  let presentDefault : WidgetResponse := { widget := some default }
  assertGenerated
    (legacyEncodeWithOptions WidgetResponse.toMessageWithOptions
      EncodeOptions.default presentDefault)
    (WidgetResponse.encode presentDefault)
    "present default singular message"
  let presentDefaultBytes ← ofExcept (WidgetResponse.encode presentDefault)
  assertEq presentDefaultBytes (ByteArray.mk #[0x0a, 0x00])
    "present default child must emit a zero-length message"

  for widget in widgetCorpus do
    let response : WidgetResponse := { widget := some widget }
    assertGenerated
      (legacyEncodeWithOptions WidgetResponse.toMessageWithOptions
        EncodeOptions.default response)
      (WidgetResponse.encode response)
      s!"singular widget id={widget.id}"
    assertGenerated
      (legacyEncodeWithOptions WidgetResponse.toMessageWithOptions
        EncodeOptions.withDeterministic response)
      (WidgetResponse.encodeWithOptions EncodeOptions.withDeterministic response)
      s!"deterministic singular widget id={widget.id}"
    let plan ← ofExcept (WidgetResponse.«_pb$directPlanWithOptions»
      EncodeOptions.default response)
    let bytes ← ofExcept (WidgetResponse.encode response)
    assertEq plan.size bytes.size s!"singular widget plan size id={widget.id}"

def testBool : IO Unit := do
  let falseValue : DeleteWidgetResponse := { deleted := false }
  let trueValue : DeleteWidgetResponse := { deleted := true }
  assertGenerated
    (legacyEncodeWithOptions DeleteWidgetResponse.toMessageWithOptions
      EncodeOptions.default falseValue)
    (DeleteWidgetResponse.encode falseValue)
    "false bool"
  assertGenerated
    (legacyEncodeWithOptions DeleteWidgetResponse.toMessageWithOptions
      EncodeOptions.default trueValue)
    (DeleteWidgetResponse.encode trueValue)
    "true bool"
  assertEq (← ofExcept (DeleteWidgetResponse.encode falseValue)) ByteArray.empty
    "false bool must be omitted"
  assertEq (← ofExcept (DeleteWidgetResponse.encode trueValue))
    (ByteArray.mk #[0x08, 0x01]) "true bool wire value"

  let unknown : DeleteWidgetResponse := {
    deleted := true
    «Unknown.Fields» := richUnknownFields
  }
  assertGenerated
    (legacyEncodeWithOptions DeleteWidgetResponse.toMessageWithOptions
      EncodeOptions.default unknown)
    (DeleteWidgetResponse.encode unknown)
    "bool with native-order unknown fields"
  assertGenerated
    (legacyEncodeWithOptions DeleteWidgetResponse.toMessageWithOptions
      EncodeOptions.withDeterministic unknown)
    (DeleteWidgetResponse.encodeWithOptions EncodeOptions.withDeterministic unknown)
    "bool with deterministic unknown fields"

def testUnknownFields : IO Unit := do
  let base := widgetCorpus[2]!
  let value : Widget := { base with «Unknown.Fields» := richUnknownFields }
  assertGenerated
    (legacyEncodeWithOptions Widget.toMessageWithOptions
      EncodeOptions.withDeterministic value)
    (Widget.encodeWithOptions EncodeOptions.withDeterministic value)
    "deterministic rich unknown fields"
  assertGenerated
    (legacyEncodeWithOptions Widget.toMessageWithOptions EncodeOptions.default value)
    (Widget.encode value)
    "native-order rich unknown fields"

  let nestedValue : WidgetResponse := {
    widget := some value
    «Unknown.Fields» := richUnknownFields
  }
  assertGenerated
    (legacyEncodeWithOptions WidgetResponse.toMessageWithOptions
      EncodeOptions.default nestedValue)
    (WidgetResponse.encode nestedValue)
    "singular child and parent native-order unknown fields"
  assertGenerated
    (legacyEncodeWithOptions WidgetResponse.toMessageWithOptions
      EncodeOptions.withDeterministic nestedValue)
    (WidgetResponse.encodeWithOptions EncodeOptions.withDeterministic nestedValue)
    "singular child and parent deterministic unknown fields"

  -- Legacy `wire_mapWithOptions` emits no records for an empty value array, so
  -- an otherwise-invalid key is intentionally not validated in this edge case.
  let emptyInvalid : Widget := {
    base with
    «Unknown.Fields» := (Std.HashMap.emptyWithCapacity 1).insert 0 #[]
  }
  assertGenerated
    (legacyEncodeWithOptions Widget.toMessageWithOptions EncodeOptions.default emptyInvalid)
    (Widget.encode emptyInvalid)
    "empty invalid unknown key"

  let invalidNumber : Widget := {
    base with
    «Unknown.Fields» := (Std.HashMap.emptyWithCapacity 1).insert 0 #[.VARINT 1]
  }
  assertGenerated
    (legacyEncodeWithOptions Widget.toMessageWithOptions EncodeOptions.default invalidNumber)
    (Widget.encode invalidNumber)
    "invalid unknown field number"

  let invalidVarint : Widget := {
    base with
    «Unknown.Fields» :=
      (Std.HashMap.emptyWithCapacity 1).insert 101 #[.VARINT UInt64.size]
  }
  assertGenerated
    (legacyEncodeWithOptions Widget.toMessageWithOptions EncodeOptions.default invalidVarint)
    (Widget.encode invalidVarint)
    "overflowing unknown varint"

  -- Known fields (including nested messages) precede the parent's unknown
  -- fields. Pin that an invalid child is therefore reported before a distinct
  -- invalid parent unknown field.
  let invalidParent : ListWidgetsResponse := {
    widgets := #[invalidVarint]
    «Unknown.Fields» := (Std.HashMap.emptyWithCapacity 1).insert 0 #[.VARINT 1]
  }
  let legacyParent := legacyEncodeWithOptions ListWidgetsResponse.toMessageWithOptions
    EncodeOptions.default invalidParent
  match legacyParent with
  | .error .invalidVarint => pure ()
  | .error err => throw (IO.userError s!"nested first-error oracle changed: {err}")
  | .ok _ => throw (IO.userError "nested first-error oracle unexpectedly succeeded")
  assertGenerated legacyParent (ListWidgetsResponse.encode invalidParent)
    "nested child-before-parent error ordering"

  let invalidSingularParent : WidgetResponse := {
    widget := some invalidVarint
    «Unknown.Fields» := (Std.HashMap.emptyWithCapacity 1).insert 0 #[.VARINT 1]
  }
  let legacySingularParent := legacyEncodeWithOptions WidgetResponse.toMessageWithOptions
    EncodeOptions.default invalidSingularParent
  match legacySingularParent with
  | .error .invalidVarint => pure ()
  | .error err => throw (IO.userError s!"singular first-error oracle changed: {err}")
  | .ok _ => throw (IO.userError "singular first-error oracle unexpectedly succeeded")
  assertGenerated legacySingularParent (WidgetResponse.encode invalidSingularParent)
    "singular child-before-parent error ordering"

def fallbackValue : FallbackEnvelope :=
  { count := -7
  , labels := Std.HashMap.ofList [("z", (9 : Int32)), ("a", 1)]
  , choice := some (.text "fallback")
  , widgets := widgetCorpus
  }

def testFallbackSemantics : IO Unit := do
  assertGenerated
    (legacyEncodeWithOptions FallbackEnvelope.toMessageWithOptions
      EncodeOptions.withDeterministic fallbackValue)
    (FallbackEnvelope.encodeWithOptions EncodeOptions.withDeterministic fallbackValue)
    "map/oneof fallback"
  let parent : FallbackList := { entries := #[fallbackValue, default] }
  assertGenerated
    (legacyEncodeWithOptions FallbackList.toMessageWithOptions
      EncodeOptions.withDeterministic parent)
    (FallbackList.encodeWithOptions EncodeOptions.withDeterministic parent)
    "direct parent with fallback children"
  let plan ← ofExcept (FallbackList.«_pb$directPlanWithOptions»
    EncodeOptions.withDeterministic parent)
  let bytes ← ofExcept (FallbackList.encodeWithOptions
    EncodeOptions.withDeterministic parent)
  assertEq plan.size bytes.size "fallback child plan size"

def testImportedChildren : IO Unit := do
  let list : ImportedChildList := {
    children := #[{ id := 7, label := "generated" }, { id := 128, label := "跨模块" }]
  }
  assertGenerated
    (legacyEncodeWithOptions ImportedChildList.toMessageWithOptions
      EncodeOptions.default list)
    (ImportedChildList.encode list)
    "child declared in another file"

def invalidWidgetWith (fieldNumber : Nat) (value : ProtoVal) : Widget := {
  widgetCorpus[1]! with
  «Unknown.Fields» := (Std.HashMap.emptyWithCapacity 1).insert fieldNumber #[value]
}

def testInterleavedChildren : IO Unit := do
  let value : InterleavedChildren := {
    first := some widgetCorpus[1]!
    widgets := widgetCorpus.extract 2 4
    fallback := some fallbackValue
    generated := #[{ id := 8, label := "generated" }]
    last := some widgetCorpus[4]!
    «Unknown.Fields» := richUnknownFields
  }
  assertGenerated
    (legacyEncodeWithOptions InterleavedChildren.toMessageWithOptions
      EncodeOptions.default value)
    (InterleavedChildren.encode value)
    "interleaved singular/repeated native order"
  assertGenerated
    (legacyEncodeWithOptions InterleavedChildren.toMessageWithOptions
      EncodeOptions.withDeterministic value)
    (InterleavedChildren.encodeWithOptions EncodeOptions.withDeterministic value)
    "interleaved singular/repeated deterministic order"
  let plan ← ofExcept (InterleavedChildren.«_pb$directPlanWithOptions»
    EncodeOptions.withDeterministic value)
  let bytes ← ofExcept (InterleavedChildren.encodeWithOptions
    EncodeOptions.withDeterministic value)
  assertEq plan.size bytes.size "interleaved plan size"

  -- Field 1 must fail before the repeated field 2, even though their plan
  -- containers have different shapes.
  let firstInvalid : InterleavedChildren := {
    value with
    first := some (invalidWidgetWith 0 (.VARINT 1))
    widgets := #[invalidWidgetWith 101 (.VARINT UInt64.size)]
  }
  let firstLegacy := legacyEncodeWithOptions InterleavedChildren.toMessageWithOptions
    EncodeOptions.default firstInvalid
  match firstLegacy with
  | .error (.userError _) => pure ()
  | .error err => throw (IO.userError s!"first interleaved error oracle changed: {err}")
  | .ok _ => throw (IO.userError "first interleaved error oracle unexpectedly succeeded")
  assertGenerated firstLegacy (InterleavedChildren.encode firstInvalid)
    "singular-before-repeated field error ordering"

  -- With fields 1 and 2 valid, the generic-path singular field 3 must fail
  -- before the direct singular field 5 and the parent's unknown fields.
  let legacyInvalid : InterleavedChildren := {
    value with
    fallback := some { fallbackValue with
      «Unknown.Fields» := (Std.HashMap.emptyWithCapacity 1).insert 101 #[.VARINT UInt64.size] }
    last := some (invalidWidgetWith 0 (.VARINT 1))
    «Unknown.Fields» := (Std.HashMap.emptyWithCapacity 1).insert 0 #[.VARINT 1]
  }
  let legacyThird := legacyEncodeWithOptions InterleavedChildren.toMessageWithOptions
    EncodeOptions.default legacyInvalid
  match legacyThird with
  | .error .invalidVarint => pure ()
  | .error err => throw (IO.userError s!"third interleaved error oracle changed: {err}")
  | .ok _ => throw (IO.userError "third interleaved error oracle unexpectedly succeeded")
  assertGenerated legacyThird (InterleavedChildren.encode legacyInvalid)
    "fallback-singular field-order error semantics"

def testHelperNameCollision : IO Unit := do
  let value : DirectHelperNameCollision :=
    { directPlanWithOptions := "one"
    , directPlan := "two"
    , encodeDirectWithOptions := "three"
    , encodeDirect := "four"
    }
  assertGenerated
    (legacyEncodeWithOptions DirectHelperNameCollision.toMessageWithOptions
      EncodeOptions.default value)
    (DirectHelperNameCollision.encode value)
    "direct helper name collision"

def testDirectEncode : IO Unit := do
  testWidgetCorpus
  testNestedLists
  testSingularMessages
  testBool
  testUnknownFields
  testFallbackSemantics
  testImportedChildren
  testInterleavedChildren
  testHelperNameCollision

end direct_encode

def main : IO Unit := direct_encode.testDirectEncode
