module

public import Protobuf.Google.descriptor
public import Protobuf.Codegen.Names

/-!
The schema model the source emitter works from, computed from descriptors.

Supported input is proto3, plus the proto2 subset needed for
`descriptor.proto`-style schemas: explicit-presence and `required` singular
fields and unpacked repeated fields. Groups are rejected. Extensions are not
modelled, so their values stay in a message's unknown fields, and proto2
`default` options and closed-enum handling are not applied.
-/

public section

namespace Protobuf.Codegen

open google.protobuf

inductive Scalar where
  | string | bytes | bool
  | int32 | uint32 | int64 | uint64 | sint32 | sint64
  | double | fixed64 | sfixed64 | float | fixed32 | sfixed32
  deriving Inhabited, BEq

namespace Scalar

def leanType : Scalar → String
  | .string => "_root_.String"
  | .bytes => "_root_.ByteArray"
  | .bool => "_root_.Bool"
  | .int32 | .sint32 | .sfixed32 => "_root_.Int32"
  | .uint32 | .fixed32 => "_root_.UInt32"
  | .int64 | .sint64 | .sfixed64 => "_root_.Int64"
  | .uint64 | .fixed64 => "_root_.UInt64"
  | .double => "_root_.Float"
  | .float => "_root_.Float32"

/-- The suffix naming this type's wire helpers in `Protobuf.Encoding`. -/
def wireName : Scalar → String
  | .string => "String"
  | .bytes => "Bytes"
  | .bool => "Bool"
  | .int32 => "Varint_int32"
  | .uint32 => "Varint_uint32"
  | .int64 => "Varint_int64"
  | .uint64 => "Varint_uint64"
  | .sint32 => "Varint_sint32"
  | .sint64 => "Varint_sint64"
  | .double => "I64_double"
  | .fixed64 => "I64_fixed64"
  | .sfixed64 => "I64_sfixed64"
  | .float => "I32_float"
  | .fixed32 => "I32_fixed32"
  | .sfixed32 => "I32_sfixed32"

def isLengthDelimited : Scalar → Bool
  | .string | .bytes => true
  | _ => false

def builder (s : Scalar) : String :=
  "Protobuf.Encoding.ProtoVal.of" ++ s.wireName

def decoder? (s : Scalar) : String :=
  "Protobuf.Encoding.Message.get" ++ s.wireName ++ "?"

/-- Accepts both packed and unpacked records. -/
def decoderRep (s : Scalar) : String :=
  if s.isLengthDelimited then
    "Protobuf.Encoding.Message.getExpanded" ++ s.wireName
  else
    "Protobuf.Encoding.Message.getRepeated" ++ s.wireName

def zero : Scalar → String
  | .bool => "_root_.Bool.false"
  | .string => "\"\""
  | .bytes => "_root_.ByteArray.empty"
  | _ => "0"

/-- Whether the term `e` holds the type's zero value. -/
def isZero (s : Scalar) (e : String) : String :=
  match s with
  | .bool => s!"({e} == _root_.Bool.false)"
  | .string | .bytes => s!"{e}.isEmpty"
  | .float | .double => s!"({e}.toBits == 0)"
  | _ => s!"({e} == 0)"

def isMapKey : Scalar → Bool
  | .bytes | .double | .float => false
  | _ => true

end Scalar

/-- The element type of a field. References are full Lean names. -/
inductive ValueType where
  | scalar (s : Scalar)
  | enum (ref : String)
  | message (ref : String) (fullName : String)
  deriving Inhabited

namespace ValueType

def leanType : ValueType → String
  | .scalar s => s.leanType
  | .enum ref => ref
  | .message ref _ => ref

def isMessage : ValueType → Bool
  | .message .. => true
  | _ => false

/-- A function term from a value to its wire value. `options` names the
encode options in scope. -/
def builder (options : String := "options") : ValueType → String
  | .scalar s => s.builder
  | .enum ref => s!"{ref}.builder"
  | .message ref _ =>
      s!"(Protobuf.Encoding.Generated.messageValue ({ref}.toMessageWithOptions {options}))"

/-- Scalars and enums only: reads the last value of a field. -/
def decoder? : ValueType → String
  | .scalar s => s.decoder?
  | .enum ref => s!"{ref}.decoder?"
  | .message ref _ => s!"{ref}.decoder?"

/-- Scalars and enums only: reads every value of a field. -/
def decoderRep : ValueType → String
  | .scalar s => s.decoderRep
  | .enum ref => s!"{ref}.decoder_rep"
  | .message ref _ => s!"{ref}.decoder_rep"

/-- The value an absent map entry field takes. -/
def zero : ValueType → String
  | .scalar s => s.zero
  | .enum ref => s!"{ref}.«Default.Value»"
  | .message ref _ => s!"{ref}.«Default.Value»"

/-- Scalars and enums only. -/
def isZero (t : ValueType) (e : String) : String :=
  match t with
  | .scalar s => s.isZero e
  | .enum ref => s!"({e} == {ref}.«Default.Value»)"
  | .message .. => "_root_.Bool.false"

end ValueType

inductive Presence where
  /-- A scalar or enum stored directly; its zero value is not serialized. -/
  | implicit
  /-- Stored as an `Option`. -/
  | explicit
  /-- proto2 `required`. -/
  | required
  deriving Inhabited, BEq

inductive Shape where
  | singular (presence : Presence) (type : ValueType)
  | repeated (type : ValueType) (packed : Bool)
  /-- `recursive` selects the array-backed map for a value type declared in
  the same recursive group, where `Std.HashMap` is not strictly positive. -/
  | map (key : Scalar) (value : ValueType) (recursive : Bool)
  /-- The pseudo-field holding a oneof's active member. -/
  | oneof (ref : String)
  deriving Inhabited

structure Field where
  /-- Protobuf name, with a trailing `_` if it would shadow a generated helper. -/
  name : String
  ident : String
  number : Nat
  shape : Shape
  deprecated : Bool := false
  /-- The schema marks this singular field `optional`. A proto3 submessage has
  presence either way; the mark only excludes it from direct encoding. -/
  declaredOptional : Bool := false
  deriving Inhabited

namespace Field

/-- Whether the Lean field holds the value directly rather than in a container. -/
def isStrict (f : Field) : Bool :=
  match f.shape with
  | .singular .implicit _ => true
  | .singular .required t => !t.isMessage
  | _ => false

def isOptionShaped (f : Field) : Bool :=
  match f.shape with
  | .singular .explicit _ => true
  | .singular .implicit t | .singular .required t => t.isMessage
  | .oneof _ => true
  | _ => false

def leanType (f : Field) : String :=
  match f.shape with
  | .singular presence t =>
      if presence == .explicit || t.isMessage then s!"_root_.Option {t.leanType}" else t.leanType
  | .repeated t _ => s!"_root_.Array {t.leanType}"
  | .map key value recursive =>
      let map := if recursive then "Protobuf.RecursiveMap" else "_root_.Std.HashMap"
      s!"{map} {key.leanType} {value.leanType}"
  | .oneof ref => s!"_root_.Option {ref}"

/-- The default written in the structure declaration. -/
def ctorDefault (f : Field) : String :=
  match f.shape with
  | .singular presence t =>
      if presence == .explicit || t.isMessage then "_root_.Option.none" else t.zero
  | .repeated .. => "#[]"
  | .map .. => "{}"
  | .oneof _ => "_root_.Option.none"

/-- The field's value in `«Default.Value»`. -/
def defaultValue (f : Field) : String :=
  match f.shape with
  | .singular presence t =>
      if presence == .explicit || t.isMessage then "_root_.Option.none"
      else match t with
        | .scalar _ => "_root_.Inhabited.default"
        | _ => t.zero
  | .repeated .. => "#[]"
  | .map .. => "{}"
  | .oneof _ => "_root_.Option.none"

end Field

structure OneofMember where
  name : String
  ident : String
  number : Nat
  type : ValueType
  deriving Inhabited

structure Oneof where
  /-- Components of the generated sum type's name, ending in `<oneof>_Type`. -/
  parts : List String
  fullName : String
  members : Array OneofMember
  deriving Inhabited

structure Message where
  parts : List String
  fullName : String
  fields : Array Field
  oneofs : Array Oneof
  deprecated : Bool := false
  deriving Inhabited

structure EnumValue where
  name : String
  ident : String
  number : Int32
  deprecated : Bool := false
  deriving Inhabited

structure Enum where
  parts : List String
  values : Array EnumValue
  allowAlias : Bool := false
  deprecated : Bool := false
  deriving Inhabited

/-- Field names that generated helpers already use on every message. -/
def reservedFieldNames : List String :=
  [ "toMessage", "fromMessage", "fromMessage?", "builder", "merge", "decoder?", "decoder_rep",
    "decoder_rep_packed", "Default.Value", "Unknown.Fields", "encode", "decode" ]

/-- Value names that generated helpers already use on every enum. -/
def reservedEnumValueNames : List String :=
  [ "toInt32", "fromInt32", "builder", "decoder?", "decoder_rep", "decoder_rep_packed",
    "Default.Value", "Unknown.Value" ]

def sanitizeFieldName (name : String) : String :=
  if reservedFieldNames.contains name then name ++ "_" else name

def sanitizeEnumValueName (name : String) : String :=
  if reservedEnumValueNames.contains name then name ++ "_" else name

def declName (parts : List String) : String := quoteParts parts

/-- Reference to a schema type by its full name. It is not root-qualified:
declarations of one mutual group see each other only under their plain names. -/
def typeRef (parts : List String) : String := quoteParts parts

def dotted (parts : List String) : String := ".".intercalate parts

namespace Analyze

private def required (what : String) : Option α → Except String α
  | some value => pure value
  | none => throw s!"descriptor is missing {what}"

private def scalarOf : FieldDescriptorProto.Type → Option Scalar
  | .TYPE_DOUBLE => some .double
  | .TYPE_FLOAT => some .float
  | .TYPE_INT64 => some .int64
  | .TYPE_UINT64 => some .uint64
  | .TYPE_INT32 => some .int32
  | .TYPE_FIXED64 => some .fixed64
  | .TYPE_FIXED32 => some .fixed32
  | .TYPE_BOOL => some .bool
  | .TYPE_STRING => some .string
  | .TYPE_BYTES => some .bytes
  | .TYPE_UINT32 => some .uint32
  | .TYPE_SFIXED32 => some .sfixed32
  | .TYPE_SFIXED64 => some .sfixed64
  | .TYPE_SINT32 => some .sint32
  | .TYPE_SINT64 => some .sint64
  | _ => none

/-- The element type of a field. protoc always records type names fully
qualified, with a leading dot. -/
def valueType (field : FieldDescriptorProto) : Except String ValueType := do
  let type ← required "a field type" field.type
  match type with
  | .TYPE_MESSAGE =>
      let raw ← required "a field type name" field.type_name
      let parts := nameParts raw
      pure (.message (typeRef parts) (dotted parts))
  | .TYPE_ENUM =>
      let raw ← required "a field type name" field.type_name
      pure (.enum (typeRef (nameParts raw)))
  | .TYPE_GROUP => throw s!"field {field.name.getD "?"}: groups are not supported"
  | other =>
      match scalarOf other with
      | some s => pure (.scalar s)
      | none => throw s!"field {field.name.getD "?"}: unknown field type"

private def fieldNumber (field : FieldDescriptorProto) : Except String Nat := do
  let number ← required "a field number" field.number
  if number < 0 then
    throw s!"field {field.name.getD "?"}: negative field number"
  pure number.toUInt32.toNat

private def isDeprecated (options : Option FieldOptions) : Bool :=
  (options.bind (·.deprecated)).getD false

private def isMapEntry (msg : DescriptorProto) : Bool :=
  (msg.options.bind (·.map_entry)).getD false

/-- Fields that belong to a real oneof. proto3 `optional` fields carry a
synthetic oneof and are ordinary fields. -/
private def oneofIndex? (field : FieldDescriptorProto) : Option Nat :=
  match field.oneof_index with
  | some index =>
      if field.proto3_optional.getD false || index < 0 then none else some index.toUInt32.toNat
  | none => none

/-- `recursive` reports whether a message type is declared in the same
recursive group as `owner`. -/
def ordinaryField (proto3 : Bool) (owner : DescriptorProto) (ownerParts : List String)
    (recursive : String → Bool) (field : FieldDescriptorProto) : Except String Field := do
  let rawName ← required "a field name" field.name
  let name := sanitizeFieldName rawName
  let number ← fieldNumber field
  let deprecated := isDeprecated field.options
  let type ← valueType field
  let label := field.label.getD .LABEL_OPTIONAL
  let shape ← match label with
    | .LABEL_REPEATED =>
        let entry? : Option DescriptorProto :=
          match type with
          | .message _ fullName =>
              owner.nested_type.find? fun nested =>
                isMapEntry nested && fullName == dotted (ownerParts ++ [nested.name.getD ""])
          | _ => none
        match entry? with
        | some entry =>
            let keyField ← required "a map key field"
              (entry.field.find? fun f => f.number == some (1 : Int32))
            let valueField ← required "a map value field"
              (entry.field.find? fun f => f.number == some (2 : Int32))
            let key ← match ← valueType keyField with
              | .scalar s =>
                  if s.isMapKey then pure s
                  else throw s!"field {rawName}: map key must be an integral type, bool, or string"
              | _ => throw s!"field {rawName}: map key must be a scalar type"
            let value ← valueType valueField
            let isRecursive := match value with
              | .message _ fullName => recursive fullName
              | _ => false
            pure (Shape.map key value isRecursive)
        | none =>
            let packable := match type with
              | .scalar s => !s.isLengthDelimited
              | .enum _ => true
              | .message .. => false
            let packed := match field.options.bind (·.packed) with
              | some packed => packed && packable
              | none => proto3 && packable
            pure (Shape.repeated type packed)
    | .LABEL_REQUIRED => pure (Shape.singular .required type)
    | .LABEL_OPTIONAL =>
        if type.isMessage then
          pure (Shape.singular .explicit type)
        else if proto3 && !(field.proto3_optional.getD false) then
          pure (Shape.singular .implicit type)
        else
          pure (Shape.singular .explicit type)
    | _ => throw s!"field {rawName}: unknown cardinality"
  let declaredOptional := label == .LABEL_OPTIONAL && (!proto3 || field.proto3_optional.getD false)
  pure { name, ident := quotePart name, number, shape, deprecated, declaredOptional }

def oneofMember (field : FieldDescriptorProto) : Except String OneofMember := do
  let rawName ← required "a field name" field.name
  let name := sanitizeFieldName rawName
  match field.label.getD .LABEL_OPTIONAL with
  | .LABEL_OPTIONAL => pure ()
  | _ => throw s!"field {rawName}: oneof members cannot be repeated or required"
  pure { name, ident := quotePart name, number := ← fieldNumber field, type := ← valueType field }

def message (proto3 : Bool) (recursive : String → Bool) (parts : List String)
    (msg : DescriptorProto) : Except String Message := do
  if (msg.options.bind (·.message_set_wire_format)).getD false then
    throw s!"message {dotted parts}: message_set_wire_format is not supported"
  let mut fields := #[]
  let mut groups : Std.HashMap Nat (Array OneofMember) := {}
  for field in msg.field do
    match oneofIndex? field with
    | some index =>
        if index >= msg.oneof_decl.size then
          throw s!"message {dotted parts}: oneof index {index} is out of bounds"
        let member ← oneofMember field
        groups := groups.alter index fun members => some ((members.getD #[]).push member)
    | none => fields := fields.push (← ordinaryField proto3 msg parts recursive field)
  let mut oneofs := #[]
  for index in [:msg.oneof_decl.size] do
    if let some members := groups[index]? then
      let name ← required "a oneof name" (msg.oneof_decl[index]!).name
      let oneofParts := parts ++ [name ++ "_Type"]
      oneofs := oneofs.push
        { parts := oneofParts, fullName := dotted (parts ++ [name]), members : Oneof }
      fields := fields.push
        { name, ident := quotePart name, number := 0, shape := .oneof (typeRef oneofParts) }
  pure {
    parts, fullName := dotted parts, fields, oneofs
    deprecated := (msg.options.bind (·.deprecated)).getD false }

def enum (parts : List String) (e : EnumDescriptorProto) : Except String Enum := do
  if e.value.isEmpty then
    throw s!"enum {dotted parts} declares no values"
  let values ← e.value.mapM fun value => do
    let rawName ← required "an enum value name" value.name
    let name := sanitizeEnumValueName rawName
    let number ← required "an enum value number" value.number
    pure ({
      name, ident := quotePart name, number
      deprecated := (value.options.bind (·.deprecated)).getD false } : EnumValue)
  pure {
    parts, values
    allowAlias := (e.options.bind (·.allow_alias)).getD false
    deprecated := (e.options.bind (·.deprecated)).getD false }

def isMapEntryMessage (msg : DescriptorProto) : Bool := isMapEntry msg

end Analyze

end Protobuf.Codegen
