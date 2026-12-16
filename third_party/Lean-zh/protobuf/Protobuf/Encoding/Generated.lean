module

public import Protobuf.Encoding.Builder
public import Protobuf.Encoding.Unwire

/-!
Building blocks shared by generated message codecs. Generated modules call
these by their full names, so every definition here is part of the contract
between `protoc-gen-lean4` and the runtime.
-/

public section

namespace Protobuf.Encoding.Generated

/-- Wire values of fields a message type does not declare, by field number. -/
abbrev UnknownFields := Std.HashMap Nat (Array ProtoVal)

/-- Records one wire record as an unknown field. -/
@[inline]
def keepUnknown (fields : UnknownFields) (r : Record) : UnknownFields :=
  fields.alter r.fieldNum fun
    | none => some #[r.value]
    | some vals => some (vals.push r.value)

/-- Records several values of one field number as unknown; no values leave the
set unchanged. -/
@[inline]
def keepUnknownValues (fields : UnknownFields) (fieldNum : Nat) (vals : Array ProtoVal) :
    UnknownFields :=
  if vals.isEmpty then
    fields
  else
    fields.alter fieldNum fun
      | none => some vals
      | some old => some (old ++ vals)

/-- A record whose wire type does not fit its declared field is not an error:
`unknown` supplies the state that keeps it as an unknown field instead. -/
@[inline]
def orUnknown (decoded : Except ProtoError α) (unknown : Unit → α) : Except ProtoError α :=
  match decoded with
  | .ok value => pure value
  | .error (.invalidWireType _) => pure (unknown ())
  | .error err => throw err

/-- Outcome of offering a record to a oneof: `true` means the oneof owns the
field number and decodes it later in wire order, `false` passes the record to
`otherwise`, and a wire-type mismatch keeps it as an unknown field. -/
@[inline]
def oneofRecord (validated : Except ProtoError Bool) (state : α)
    (otherwise : Unit → Except ProtoError α) (unknown : Unit → α) : Except ProtoError α :=
  match validated with
  | .ok true => pure state
  | .ok false => otherwise ()
  | .error (.invalidWireType _) => pure (unknown ())
  | .error err => throw err

/-- Decode a singular message field into its previous value. Applying records
directly preserves the difference between an absent scalar and a wire value of
zero, which is lost once a proto3 submessage has been decoded in isolation.
Parse each length-delimited part independently so a truncated part cannot be
completed by the bytes of the next one. -/
def decodeMessageField (decodeInto : DecodeOptions → Nat → Option α → Message → Except ProtoError α)
    (options : DecodeOptions) (depth : Nat) (msg : Message) (fieldNum : Nat)
    (previous : Option α) : Except ProtoError (Option α) := do
  let parts ← Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.foldlM (init := previous) fun current part => do
    return some (← decodeInto options (depth + 1) current part)

/-- Wrong-wire records inside a map entry are ignored. Merge all valid
occurrences of its message-valued field in wire order. -/
def mapMessageValue (decode : DecodeOptions → Nat → Message → Nat → Except ProtoError (Option α))
    (options : DecodeOptions) (depth : Nat) (entry : Message) : Except ProtoError (Option α) :=
  decode options depth ⟨entry.records.filter (·.value.isLEN)⟩ 2

/-- Protobuf merge of an optional submessage: two present values merge, and a
present value wins over an absent one. -/
@[inline]
def mergeOption (merge : α → α → α) : Option α → Option α → Option α
  | some old, some new => some (merge old new)
  | none, some new => some new
  | some old, none => some old
  | none, none => none

/-- Appends field `num` with a value. -/
@[inline]
def set (num : Nat) (value : Except ProtoError ProtoVal) (msg : Message) :
    Except ProtoError Message := do
  let v ← value
  pure (msg.set num v)

/-- Appends field `num` when a value is present. -/
@[inline]
def setOption (num : Nat) (value : Except ProtoError (Option ProtoVal)) (msg : Message) :
    Except ProtoError Message := do
  if let some v ← value then
    pure (msg.set num v)
  else
    pure msg

/-- Appends one record of field `num` per value. -/
@[inline]
def setRepeated (num : Nat) (values : Except ProtoError (Array ProtoVal)) (msg : Message) :
    Except ProtoError Message := do
  let xs ← values
  pure (xs.foldl (init := msg) fun acc x => acc.set num x)

/-- Appends field `num` once, with all values in packed form. -/
@[inline]
def setPacked (num : Nat) (values : Except ProtoError (Array ProtoVal)) (msg : Message) :
    Except ProtoError Message := do
  let xs ← values
  pure (msg.set num (ProtoVal.of_packed xs))

/-- Serializes a submessage as a length-delimited value. -/
@[inline]
def messageValue (toMessage : α → Except ProtoError Message) (value : α) :
    Except ProtoError ProtoVal := do
  let m ← toMessage value
  ProtoVal.ofMessage m

/-- Serializes map entries as `(key = 1, value = 2)` submessages. Deterministic
encoding orders them by key. -/
@[inline]
def mapEntries [Ord κ] (deterministic : Bool) (entries : Array (κ × ν))
    (key : κ → Except ProtoError ProtoVal) (value : ν → Except ProtoError ProtoVal) :
    Except ProtoError (Array ProtoVal) := do
  let entries :=
    if deterministic then
      (entries.toList.mergeSort (fun a b => compare a.1 b.1 == Ordering.lt)).toArray
    else
      entries
  entries.mapM fun (entryKey, entryValue) => do
    let submsg := Message.emptyWithCapacity 2
    let submsg ← set 1 (key entryKey) submsg
    let submsg ← set 2 (value entryValue) submsg
    ProtoVal.ofMessage submsg

/-- Appends the record of the active oneof member, if any. -/
@[inline]
def addOneof (toMessage : α → Except ProtoError Message) (value : Option α) (msg : Message) :
    Except ProtoError Message := do
  let sub? ← value.mapM toMessage
  pure ((sub?.map fun sub => Message.combine msg sub).getD msg)

/-- A message holding only the given oneof member record. -/
@[inline]
def memberMessage (num : Nat) (value : Except ProtoError ProtoVal) : Except ProtoError Message :=
  (fun v => Message.mk #[Record.mk num v]) <$> value

end Protobuf.Encoding.Generated
