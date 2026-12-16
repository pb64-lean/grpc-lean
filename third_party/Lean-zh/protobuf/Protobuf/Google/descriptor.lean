module

public import Protobuf.Encoding

public section

set_option maxRecDepth 16384
set_option maxHeartbeats 0
set_option linter.unusedVariables false

inductive google.protobuf.Edition where
  | EDITION_UNKNOWN
  | EDITION_LEGACY
  | EDITION_PROTO2
  | EDITION_PROTO3
  | EDITION_2023
  | EDITION_2024
  | EDITION_UNSTABLE
  | EDITION_1_TEST_ONLY
  | EDITION_2_TEST_ONLY
  | EDITION_99997_TEST_ONLY
  | EDITION_99998_TEST_ONLY
  | EDITION_99999_TEST_ONLY
  | EDITION_MAX
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.Edition.«Default.Value» : google.protobuf.Edition :=
  google.protobuf.Edition.EDITION_UNKNOWN

end

mutual

instance google.protobuf.Edition.instInhabited? : _root_.Inhabited google.protobuf.Edition :=
  ⟨google.protobuf.Edition.EDITION_UNKNOWN⟩

end

mutual

partial def google.protobuf.Edition.toInt32 : google.protobuf.Edition → _root_.Int32
  | google.protobuf.Edition.EDITION_UNKNOWN => 0
  | google.protobuf.Edition.EDITION_LEGACY => 900
  | google.protobuf.Edition.EDITION_PROTO2 => 998
  | google.protobuf.Edition.EDITION_PROTO3 => 999
  | google.protobuf.Edition.EDITION_2023 => 1000
  | google.protobuf.Edition.EDITION_2024 => 1001
  | google.protobuf.Edition.EDITION_UNSTABLE => 9999
  | google.protobuf.Edition.EDITION_1_TEST_ONLY => 1
  | google.protobuf.Edition.EDITION_2_TEST_ONLY => 2
  | google.protobuf.Edition.EDITION_99997_TEST_ONLY => 99997
  | google.protobuf.Edition.EDITION_99998_TEST_ONLY => 99998
  | google.protobuf.Edition.EDITION_99999_TEST_ONLY => 99999
  | google.protobuf.Edition.EDITION_MAX => 2147483647
  | google.protobuf.Edition.«Unknown.Value» raw => raw

partial def google.protobuf.Edition.fromInt32 : _root_.Int32 → google.protobuf.Edition
  | 0 => google.protobuf.Edition.EDITION_UNKNOWN
  | 900 => google.protobuf.Edition.EDITION_LEGACY
  | 998 => google.protobuf.Edition.EDITION_PROTO2
  | 999 => google.protobuf.Edition.EDITION_PROTO3
  | 1000 => google.protobuf.Edition.EDITION_2023
  | 1001 => google.protobuf.Edition.EDITION_2024
  | 9999 => google.protobuf.Edition.EDITION_UNSTABLE
  | 1 => google.protobuf.Edition.EDITION_1_TEST_ONLY
  | 2 => google.protobuf.Edition.EDITION_2_TEST_ONLY
  | 99997 => google.protobuf.Edition.EDITION_99997_TEST_ONLY
  | 99998 => google.protobuf.Edition.EDITION_99998_TEST_ONLY
  | 99999 => google.protobuf.Edition.EDITION_99999_TEST_ONLY
  | 2147483647 => google.protobuf.Edition.EDITION_MAX
  | raw => google.protobuf.Edition.«Unknown.Value» raw

partial def google.protobuf.Edition.isKnown : google.protobuf.Edition → _root_.Bool
  | google.protobuf.Edition.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.Edition.builder : google.protobuf.Edition → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.Edition.toInt32 val)

partial def google.protobuf.Edition.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.Edition) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.Edition.fromInt32

partial def google.protobuf.Edition.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.Edition) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.Edition.fromInt32

partial def google.protobuf.Edition.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.Edition) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.Edition.fromInt32

end

inductive google.protobuf.SymbolVisibility where
  | VISIBILITY_UNSET
  | VISIBILITY_LOCAL
  | VISIBILITY_EXPORT
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.SymbolVisibility.«Default.Value» : google.protobuf.SymbolVisibility :=
  google.protobuf.SymbolVisibility.VISIBILITY_UNSET

end

mutual

instance google.protobuf.SymbolVisibility.instInhabited? : _root_.Inhabited google.protobuf.SymbolVisibility :=
  ⟨google.protobuf.SymbolVisibility.VISIBILITY_UNSET⟩

end

mutual

partial def google.protobuf.SymbolVisibility.toInt32 : google.protobuf.SymbolVisibility → _root_.Int32
  | google.protobuf.SymbolVisibility.VISIBILITY_UNSET => 0
  | google.protobuf.SymbolVisibility.VISIBILITY_LOCAL => 1
  | google.protobuf.SymbolVisibility.VISIBILITY_EXPORT => 2
  | google.protobuf.SymbolVisibility.«Unknown.Value» raw => raw

partial def google.protobuf.SymbolVisibility.fromInt32 : _root_.Int32 → google.protobuf.SymbolVisibility
  | 0 => google.protobuf.SymbolVisibility.VISIBILITY_UNSET
  | 1 => google.protobuf.SymbolVisibility.VISIBILITY_LOCAL
  | 2 => google.protobuf.SymbolVisibility.VISIBILITY_EXPORT
  | raw => google.protobuf.SymbolVisibility.«Unknown.Value» raw

partial def google.protobuf.SymbolVisibility.isKnown : google.protobuf.SymbolVisibility → _root_.Bool
  | google.protobuf.SymbolVisibility.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.SymbolVisibility.builder : google.protobuf.SymbolVisibility → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.SymbolVisibility.toInt32 val)

partial def google.protobuf.SymbolVisibility.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.SymbolVisibility) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.SymbolVisibility.fromInt32

partial def google.protobuf.SymbolVisibility.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.SymbolVisibility) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.SymbolVisibility.fromInt32

partial def google.protobuf.SymbolVisibility.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.SymbolVisibility) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.SymbolVisibility.fromInt32

end

inductive google.protobuf.ExtensionRangeOptions.VerificationState where
  | DECLARATION
  | UNVERIFIED
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.ExtensionRangeOptions.VerificationState.«Default.Value» : google.protobuf.ExtensionRangeOptions.VerificationState :=
  google.protobuf.ExtensionRangeOptions.VerificationState.DECLARATION

end

mutual

instance google.protobuf.ExtensionRangeOptions.VerificationState.instInhabited? : _root_.Inhabited google.protobuf.ExtensionRangeOptions.VerificationState :=
  ⟨google.protobuf.ExtensionRangeOptions.VerificationState.DECLARATION⟩

end

mutual

partial def google.protobuf.ExtensionRangeOptions.VerificationState.toInt32 : google.protobuf.ExtensionRangeOptions.VerificationState → _root_.Int32
  | google.protobuf.ExtensionRangeOptions.VerificationState.DECLARATION => 0
  | google.protobuf.ExtensionRangeOptions.VerificationState.UNVERIFIED => 1
  | google.protobuf.ExtensionRangeOptions.VerificationState.«Unknown.Value» raw => raw

partial def google.protobuf.ExtensionRangeOptions.VerificationState.fromInt32 : _root_.Int32 → google.protobuf.ExtensionRangeOptions.VerificationState
  | 0 => google.protobuf.ExtensionRangeOptions.VerificationState.DECLARATION
  | 1 => google.protobuf.ExtensionRangeOptions.VerificationState.UNVERIFIED
  | raw => google.protobuf.ExtensionRangeOptions.VerificationState.«Unknown.Value» raw

partial def google.protobuf.ExtensionRangeOptions.VerificationState.isKnown : google.protobuf.ExtensionRangeOptions.VerificationState → _root_.Bool
  | google.protobuf.ExtensionRangeOptions.VerificationState.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.ExtensionRangeOptions.VerificationState.builder : google.protobuf.ExtensionRangeOptions.VerificationState → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.ExtensionRangeOptions.VerificationState.toInt32 val)

partial def google.protobuf.ExtensionRangeOptions.VerificationState.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.ExtensionRangeOptions.VerificationState) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.ExtensionRangeOptions.VerificationState.fromInt32

partial def google.protobuf.ExtensionRangeOptions.VerificationState.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.ExtensionRangeOptions.VerificationState) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.ExtensionRangeOptions.VerificationState.fromInt32

partial def google.protobuf.ExtensionRangeOptions.VerificationState.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.ExtensionRangeOptions.VerificationState) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.ExtensionRangeOptions.VerificationState.fromInt32

end

inductive google.protobuf.FieldDescriptorProto.«Type» where
  | TYPE_DOUBLE
  | TYPE_FLOAT
  | TYPE_INT64
  | TYPE_UINT64
  | TYPE_INT32
  | TYPE_FIXED64
  | TYPE_FIXED32
  | TYPE_BOOL
  | TYPE_STRING
  | TYPE_GROUP
  | TYPE_MESSAGE
  | TYPE_BYTES
  | TYPE_UINT32
  | TYPE_ENUM
  | TYPE_SFIXED32
  | TYPE_SFIXED64
  | TYPE_SINT32
  | TYPE_SINT64
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FieldDescriptorProto.«Type».«Default.Value» : google.protobuf.FieldDescriptorProto.«Type» :=
  google.protobuf.FieldDescriptorProto.«Type».«Unknown.Value» 0

end

mutual

instance google.protobuf.FieldDescriptorProto.«Type».instInhabited? : _root_.Inhabited google.protobuf.FieldDescriptorProto.«Type» :=
  ⟨google.protobuf.FieldDescriptorProto.«Type».«Unknown.Value» 0⟩

end

mutual

partial def google.protobuf.FieldDescriptorProto.«Type».toInt32 : google.protobuf.FieldDescriptorProto.«Type» → _root_.Int32
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_DOUBLE => 1
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_FLOAT => 2
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_INT64 => 3
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_UINT64 => 4
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_INT32 => 5
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_FIXED64 => 6
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_FIXED32 => 7
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_BOOL => 8
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_STRING => 9
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_GROUP => 10
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_MESSAGE => 11
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_BYTES => 12
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_UINT32 => 13
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_ENUM => 14
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_SFIXED32 => 15
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_SFIXED64 => 16
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_SINT32 => 17
  | google.protobuf.FieldDescriptorProto.«Type».TYPE_SINT64 => 18
  | google.protobuf.FieldDescriptorProto.«Type».«Unknown.Value» raw => raw

partial def google.protobuf.FieldDescriptorProto.«Type».fromInt32 : _root_.Int32 → google.protobuf.FieldDescriptorProto.«Type»
  | 1 => google.protobuf.FieldDescriptorProto.«Type».TYPE_DOUBLE
  | 2 => google.protobuf.FieldDescriptorProto.«Type».TYPE_FLOAT
  | 3 => google.protobuf.FieldDescriptorProto.«Type».TYPE_INT64
  | 4 => google.protobuf.FieldDescriptorProto.«Type».TYPE_UINT64
  | 5 => google.protobuf.FieldDescriptorProto.«Type».TYPE_INT32
  | 6 => google.protobuf.FieldDescriptorProto.«Type».TYPE_FIXED64
  | 7 => google.protobuf.FieldDescriptorProto.«Type».TYPE_FIXED32
  | 8 => google.protobuf.FieldDescriptorProto.«Type».TYPE_BOOL
  | 9 => google.protobuf.FieldDescriptorProto.«Type».TYPE_STRING
  | 10 => google.protobuf.FieldDescriptorProto.«Type».TYPE_GROUP
  | 11 => google.protobuf.FieldDescriptorProto.«Type».TYPE_MESSAGE
  | 12 => google.protobuf.FieldDescriptorProto.«Type».TYPE_BYTES
  | 13 => google.protobuf.FieldDescriptorProto.«Type».TYPE_UINT32
  | 14 => google.protobuf.FieldDescriptorProto.«Type».TYPE_ENUM
  | 15 => google.protobuf.FieldDescriptorProto.«Type».TYPE_SFIXED32
  | 16 => google.protobuf.FieldDescriptorProto.«Type».TYPE_SFIXED64
  | 17 => google.protobuf.FieldDescriptorProto.«Type».TYPE_SINT32
  | 18 => google.protobuf.FieldDescriptorProto.«Type».TYPE_SINT64
  | raw => google.protobuf.FieldDescriptorProto.«Type».«Unknown.Value» raw

partial def google.protobuf.FieldDescriptorProto.«Type».isKnown : google.protobuf.FieldDescriptorProto.«Type» → _root_.Bool
  | google.protobuf.FieldDescriptorProto.«Type».«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FieldDescriptorProto.«Type».builder : google.protobuf.FieldDescriptorProto.«Type» → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FieldDescriptorProto.«Type».toInt32 val)

partial def google.protobuf.FieldDescriptorProto.«Type».decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldDescriptorProto.«Type») := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FieldDescriptorProto.«Type».fromInt32

partial def google.protobuf.FieldDescriptorProto.«Type».decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldDescriptorProto.«Type») := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FieldDescriptorProto.«Type».fromInt32

partial def google.protobuf.FieldDescriptorProto.«Type».decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldDescriptorProto.«Type») := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FieldDescriptorProto.«Type».fromInt32

end

inductive google.protobuf.FieldDescriptorProto.Label where
  | LABEL_OPTIONAL
  | LABEL_REPEATED
  | LABEL_REQUIRED
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FieldDescriptorProto.Label.«Default.Value» : google.protobuf.FieldDescriptorProto.Label :=
  google.protobuf.FieldDescriptorProto.Label.«Unknown.Value» 0

end

mutual

instance google.protobuf.FieldDescriptorProto.Label.instInhabited? : _root_.Inhabited google.protobuf.FieldDescriptorProto.Label :=
  ⟨google.protobuf.FieldDescriptorProto.Label.«Unknown.Value» 0⟩

end

mutual

partial def google.protobuf.FieldDescriptorProto.Label.toInt32 : google.protobuf.FieldDescriptorProto.Label → _root_.Int32
  | google.protobuf.FieldDescriptorProto.Label.LABEL_OPTIONAL => 1
  | google.protobuf.FieldDescriptorProto.Label.LABEL_REPEATED => 3
  | google.protobuf.FieldDescriptorProto.Label.LABEL_REQUIRED => 2
  | google.protobuf.FieldDescriptorProto.Label.«Unknown.Value» raw => raw

partial def google.protobuf.FieldDescriptorProto.Label.fromInt32 : _root_.Int32 → google.protobuf.FieldDescriptorProto.Label
  | 1 => google.protobuf.FieldDescriptorProto.Label.LABEL_OPTIONAL
  | 3 => google.protobuf.FieldDescriptorProto.Label.LABEL_REPEATED
  | 2 => google.protobuf.FieldDescriptorProto.Label.LABEL_REQUIRED
  | raw => google.protobuf.FieldDescriptorProto.Label.«Unknown.Value» raw

partial def google.protobuf.FieldDescriptorProto.Label.isKnown : google.protobuf.FieldDescriptorProto.Label → _root_.Bool
  | google.protobuf.FieldDescriptorProto.Label.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FieldDescriptorProto.Label.builder : google.protobuf.FieldDescriptorProto.Label → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FieldDescriptorProto.Label.toInt32 val)

partial def google.protobuf.FieldDescriptorProto.Label.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldDescriptorProto.Label) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FieldDescriptorProto.Label.fromInt32

partial def google.protobuf.FieldDescriptorProto.Label.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldDescriptorProto.Label) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FieldDescriptorProto.Label.fromInt32

partial def google.protobuf.FieldDescriptorProto.Label.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldDescriptorProto.Label) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FieldDescriptorProto.Label.fromInt32

end

inductive google.protobuf.FileOptions.OptimizeMode where
  | SPEED
  | CODE_SIZE
  | LITE_RUNTIME
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FileOptions.OptimizeMode.«Default.Value» : google.protobuf.FileOptions.OptimizeMode :=
  google.protobuf.FileOptions.OptimizeMode.«Unknown.Value» 0

end

mutual

instance google.protobuf.FileOptions.OptimizeMode.instInhabited? : _root_.Inhabited google.protobuf.FileOptions.OptimizeMode :=
  ⟨google.protobuf.FileOptions.OptimizeMode.«Unknown.Value» 0⟩

end

mutual

partial def google.protobuf.FileOptions.OptimizeMode.toInt32 : google.protobuf.FileOptions.OptimizeMode → _root_.Int32
  | google.protobuf.FileOptions.OptimizeMode.SPEED => 1
  | google.protobuf.FileOptions.OptimizeMode.CODE_SIZE => 2
  | google.protobuf.FileOptions.OptimizeMode.LITE_RUNTIME => 3
  | google.protobuf.FileOptions.OptimizeMode.«Unknown.Value» raw => raw

partial def google.protobuf.FileOptions.OptimizeMode.fromInt32 : _root_.Int32 → google.protobuf.FileOptions.OptimizeMode
  | 1 => google.protobuf.FileOptions.OptimizeMode.SPEED
  | 2 => google.protobuf.FileOptions.OptimizeMode.CODE_SIZE
  | 3 => google.protobuf.FileOptions.OptimizeMode.LITE_RUNTIME
  | raw => google.protobuf.FileOptions.OptimizeMode.«Unknown.Value» raw

partial def google.protobuf.FileOptions.OptimizeMode.isKnown : google.protobuf.FileOptions.OptimizeMode → _root_.Bool
  | google.protobuf.FileOptions.OptimizeMode.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FileOptions.OptimizeMode.builder : google.protobuf.FileOptions.OptimizeMode → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FileOptions.OptimizeMode.toInt32 val)

partial def google.protobuf.FileOptions.OptimizeMode.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FileOptions.OptimizeMode) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FileOptions.OptimizeMode.fromInt32

partial def google.protobuf.FileOptions.OptimizeMode.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FileOptions.OptimizeMode) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FileOptions.OptimizeMode.fromInt32

partial def google.protobuf.FileOptions.OptimizeMode.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FileOptions.OptimizeMode) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FileOptions.OptimizeMode.fromInt32

end

inductive google.protobuf.FieldOptions.CType where
  | STRING
  | CORD
  | STRING_PIECE
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FieldOptions.CType.«Default.Value» : google.protobuf.FieldOptions.CType :=
  google.protobuf.FieldOptions.CType.STRING

end

mutual

instance google.protobuf.FieldOptions.CType.instInhabited? : _root_.Inhabited google.protobuf.FieldOptions.CType :=
  ⟨google.protobuf.FieldOptions.CType.STRING⟩

end

mutual

partial def google.protobuf.FieldOptions.CType.toInt32 : google.protobuf.FieldOptions.CType → _root_.Int32
  | google.protobuf.FieldOptions.CType.STRING => 0
  | google.protobuf.FieldOptions.CType.CORD => 1
  | google.protobuf.FieldOptions.CType.STRING_PIECE => 2
  | google.protobuf.FieldOptions.CType.«Unknown.Value» raw => raw

partial def google.protobuf.FieldOptions.CType.fromInt32 : _root_.Int32 → google.protobuf.FieldOptions.CType
  | 0 => google.protobuf.FieldOptions.CType.STRING
  | 1 => google.protobuf.FieldOptions.CType.CORD
  | 2 => google.protobuf.FieldOptions.CType.STRING_PIECE
  | raw => google.protobuf.FieldOptions.CType.«Unknown.Value» raw

partial def google.protobuf.FieldOptions.CType.isKnown : google.protobuf.FieldOptions.CType → _root_.Bool
  | google.protobuf.FieldOptions.CType.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FieldOptions.CType.builder : google.protobuf.FieldOptions.CType → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FieldOptions.CType.toInt32 val)

partial def google.protobuf.FieldOptions.CType.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldOptions.CType) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FieldOptions.CType.fromInt32

partial def google.protobuf.FieldOptions.CType.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions.CType) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FieldOptions.CType.fromInt32

partial def google.protobuf.FieldOptions.CType.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions.CType) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FieldOptions.CType.fromInt32

end

inductive google.protobuf.FieldOptions.JSType where
  | JS_NORMAL
  | JS_STRING
  | JS_NUMBER
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FieldOptions.JSType.«Default.Value» : google.protobuf.FieldOptions.JSType :=
  google.protobuf.FieldOptions.JSType.JS_NORMAL

end

mutual

instance google.protobuf.FieldOptions.JSType.instInhabited? : _root_.Inhabited google.protobuf.FieldOptions.JSType :=
  ⟨google.protobuf.FieldOptions.JSType.JS_NORMAL⟩

end

mutual

partial def google.protobuf.FieldOptions.JSType.toInt32 : google.protobuf.FieldOptions.JSType → _root_.Int32
  | google.protobuf.FieldOptions.JSType.JS_NORMAL => 0
  | google.protobuf.FieldOptions.JSType.JS_STRING => 1
  | google.protobuf.FieldOptions.JSType.JS_NUMBER => 2
  | google.protobuf.FieldOptions.JSType.«Unknown.Value» raw => raw

partial def google.protobuf.FieldOptions.JSType.fromInt32 : _root_.Int32 → google.protobuf.FieldOptions.JSType
  | 0 => google.protobuf.FieldOptions.JSType.JS_NORMAL
  | 1 => google.protobuf.FieldOptions.JSType.JS_STRING
  | 2 => google.protobuf.FieldOptions.JSType.JS_NUMBER
  | raw => google.protobuf.FieldOptions.JSType.«Unknown.Value» raw

partial def google.protobuf.FieldOptions.JSType.isKnown : google.protobuf.FieldOptions.JSType → _root_.Bool
  | google.protobuf.FieldOptions.JSType.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FieldOptions.JSType.builder : google.protobuf.FieldOptions.JSType → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FieldOptions.JSType.toInt32 val)

partial def google.protobuf.FieldOptions.JSType.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldOptions.JSType) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FieldOptions.JSType.fromInt32

partial def google.protobuf.FieldOptions.JSType.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions.JSType) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FieldOptions.JSType.fromInt32

partial def google.protobuf.FieldOptions.JSType.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions.JSType) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FieldOptions.JSType.fromInt32

end

inductive google.protobuf.FieldOptions.OptionRetention where
  | RETENTION_UNKNOWN
  | RETENTION_RUNTIME
  | RETENTION_SOURCE
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FieldOptions.OptionRetention.«Default.Value» : google.protobuf.FieldOptions.OptionRetention :=
  google.protobuf.FieldOptions.OptionRetention.RETENTION_UNKNOWN

end

mutual

instance google.protobuf.FieldOptions.OptionRetention.instInhabited? : _root_.Inhabited google.protobuf.FieldOptions.OptionRetention :=
  ⟨google.protobuf.FieldOptions.OptionRetention.RETENTION_UNKNOWN⟩

end

mutual

partial def google.protobuf.FieldOptions.OptionRetention.toInt32 : google.protobuf.FieldOptions.OptionRetention → _root_.Int32
  | google.protobuf.FieldOptions.OptionRetention.RETENTION_UNKNOWN => 0
  | google.protobuf.FieldOptions.OptionRetention.RETENTION_RUNTIME => 1
  | google.protobuf.FieldOptions.OptionRetention.RETENTION_SOURCE => 2
  | google.protobuf.FieldOptions.OptionRetention.«Unknown.Value» raw => raw

partial def google.protobuf.FieldOptions.OptionRetention.fromInt32 : _root_.Int32 → google.protobuf.FieldOptions.OptionRetention
  | 0 => google.protobuf.FieldOptions.OptionRetention.RETENTION_UNKNOWN
  | 1 => google.protobuf.FieldOptions.OptionRetention.RETENTION_RUNTIME
  | 2 => google.protobuf.FieldOptions.OptionRetention.RETENTION_SOURCE
  | raw => google.protobuf.FieldOptions.OptionRetention.«Unknown.Value» raw

partial def google.protobuf.FieldOptions.OptionRetention.isKnown : google.protobuf.FieldOptions.OptionRetention → _root_.Bool
  | google.protobuf.FieldOptions.OptionRetention.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FieldOptions.OptionRetention.builder : google.protobuf.FieldOptions.OptionRetention → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FieldOptions.OptionRetention.toInt32 val)

partial def google.protobuf.FieldOptions.OptionRetention.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldOptions.OptionRetention) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FieldOptions.OptionRetention.fromInt32

partial def google.protobuf.FieldOptions.OptionRetention.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions.OptionRetention) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FieldOptions.OptionRetention.fromInt32

partial def google.protobuf.FieldOptions.OptionRetention.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions.OptionRetention) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FieldOptions.OptionRetention.fromInt32

end

inductive google.protobuf.FieldOptions.OptionTargetType where
  | TARGET_TYPE_UNKNOWN
  | TARGET_TYPE_FILE
  | TARGET_TYPE_EXTENSION_RANGE
  | TARGET_TYPE_MESSAGE
  | TARGET_TYPE_FIELD
  | TARGET_TYPE_ONEOF
  | TARGET_TYPE_ENUM
  | TARGET_TYPE_ENUM_ENTRY
  | TARGET_TYPE_SERVICE
  | TARGET_TYPE_METHOD
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FieldOptions.OptionTargetType.«Default.Value» : google.protobuf.FieldOptions.OptionTargetType :=
  google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_UNKNOWN

end

mutual

instance google.protobuf.FieldOptions.OptionTargetType.instInhabited? : _root_.Inhabited google.protobuf.FieldOptions.OptionTargetType :=
  ⟨google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_UNKNOWN⟩

end

mutual

partial def google.protobuf.FieldOptions.OptionTargetType.toInt32 : google.protobuf.FieldOptions.OptionTargetType → _root_.Int32
  | google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_UNKNOWN => 0
  | google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_FILE => 1
  | google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_EXTENSION_RANGE => 2
  | google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_MESSAGE => 3
  | google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_FIELD => 4
  | google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_ONEOF => 5
  | google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_ENUM => 6
  | google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_ENUM_ENTRY => 7
  | google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_SERVICE => 8
  | google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_METHOD => 9
  | google.protobuf.FieldOptions.OptionTargetType.«Unknown.Value» raw => raw

partial def google.protobuf.FieldOptions.OptionTargetType.fromInt32 : _root_.Int32 → google.protobuf.FieldOptions.OptionTargetType
  | 0 => google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_UNKNOWN
  | 1 => google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_FILE
  | 2 => google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_EXTENSION_RANGE
  | 3 => google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_MESSAGE
  | 4 => google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_FIELD
  | 5 => google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_ONEOF
  | 6 => google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_ENUM
  | 7 => google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_ENUM_ENTRY
  | 8 => google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_SERVICE
  | 9 => google.protobuf.FieldOptions.OptionTargetType.TARGET_TYPE_METHOD
  | raw => google.protobuf.FieldOptions.OptionTargetType.«Unknown.Value» raw

partial def google.protobuf.FieldOptions.OptionTargetType.isKnown : google.protobuf.FieldOptions.OptionTargetType → _root_.Bool
  | google.protobuf.FieldOptions.OptionTargetType.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FieldOptions.OptionTargetType.builder : google.protobuf.FieldOptions.OptionTargetType → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FieldOptions.OptionTargetType.toInt32 val)

partial def google.protobuf.FieldOptions.OptionTargetType.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldOptions.OptionTargetType) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FieldOptions.OptionTargetType.fromInt32

partial def google.protobuf.FieldOptions.OptionTargetType.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions.OptionTargetType) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FieldOptions.OptionTargetType.fromInt32

partial def google.protobuf.FieldOptions.OptionTargetType.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions.OptionTargetType) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FieldOptions.OptionTargetType.fromInt32

end

inductive google.protobuf.MethodOptions.IdempotencyLevel where
  | IDEMPOTENCY_UNKNOWN
  | NO_SIDE_EFFECTS
  | IDEMPOTENT
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.MethodOptions.IdempotencyLevel.«Default.Value» : google.protobuf.MethodOptions.IdempotencyLevel :=
  google.protobuf.MethodOptions.IdempotencyLevel.IDEMPOTENCY_UNKNOWN

end

mutual

instance google.protobuf.MethodOptions.IdempotencyLevel.instInhabited? : _root_.Inhabited google.protobuf.MethodOptions.IdempotencyLevel :=
  ⟨google.protobuf.MethodOptions.IdempotencyLevel.IDEMPOTENCY_UNKNOWN⟩

end

mutual

partial def google.protobuf.MethodOptions.IdempotencyLevel.toInt32 : google.protobuf.MethodOptions.IdempotencyLevel → _root_.Int32
  | google.protobuf.MethodOptions.IdempotencyLevel.IDEMPOTENCY_UNKNOWN => 0
  | google.protobuf.MethodOptions.IdempotencyLevel.NO_SIDE_EFFECTS => 1
  | google.protobuf.MethodOptions.IdempotencyLevel.IDEMPOTENT => 2
  | google.protobuf.MethodOptions.IdempotencyLevel.«Unknown.Value» raw => raw

partial def google.protobuf.MethodOptions.IdempotencyLevel.fromInt32 : _root_.Int32 → google.protobuf.MethodOptions.IdempotencyLevel
  | 0 => google.protobuf.MethodOptions.IdempotencyLevel.IDEMPOTENCY_UNKNOWN
  | 1 => google.protobuf.MethodOptions.IdempotencyLevel.NO_SIDE_EFFECTS
  | 2 => google.protobuf.MethodOptions.IdempotencyLevel.IDEMPOTENT
  | raw => google.protobuf.MethodOptions.IdempotencyLevel.«Unknown.Value» raw

partial def google.protobuf.MethodOptions.IdempotencyLevel.isKnown : google.protobuf.MethodOptions.IdempotencyLevel → _root_.Bool
  | google.protobuf.MethodOptions.IdempotencyLevel.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.MethodOptions.IdempotencyLevel.builder : google.protobuf.MethodOptions.IdempotencyLevel → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.MethodOptions.IdempotencyLevel.toInt32 val)

partial def google.protobuf.MethodOptions.IdempotencyLevel.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.MethodOptions.IdempotencyLevel) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.MethodOptions.IdempotencyLevel.fromInt32

partial def google.protobuf.MethodOptions.IdempotencyLevel.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.MethodOptions.IdempotencyLevel) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.MethodOptions.IdempotencyLevel.fromInt32

partial def google.protobuf.MethodOptions.IdempotencyLevel.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.MethodOptions.IdempotencyLevel) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.MethodOptions.IdempotencyLevel.fromInt32

end

inductive google.protobuf.FeatureSet.FieldPresence where
  | FIELD_PRESENCE_UNKNOWN
  | EXPLICIT
  | IMPLICIT
  | LEGACY_REQUIRED
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FeatureSet.FieldPresence.«Default.Value» : google.protobuf.FeatureSet.FieldPresence :=
  google.protobuf.FeatureSet.FieldPresence.FIELD_PRESENCE_UNKNOWN

end

mutual

instance google.protobuf.FeatureSet.FieldPresence.instInhabited? : _root_.Inhabited google.protobuf.FeatureSet.FieldPresence :=
  ⟨google.protobuf.FeatureSet.FieldPresence.FIELD_PRESENCE_UNKNOWN⟩

end

mutual

partial def google.protobuf.FeatureSet.FieldPresence.toInt32 : google.protobuf.FeatureSet.FieldPresence → _root_.Int32
  | google.protobuf.FeatureSet.FieldPresence.FIELD_PRESENCE_UNKNOWN => 0
  | google.protobuf.FeatureSet.FieldPresence.EXPLICIT => 1
  | google.protobuf.FeatureSet.FieldPresence.IMPLICIT => 2
  | google.protobuf.FeatureSet.FieldPresence.LEGACY_REQUIRED => 3
  | google.protobuf.FeatureSet.FieldPresence.«Unknown.Value» raw => raw

partial def google.protobuf.FeatureSet.FieldPresence.fromInt32 : _root_.Int32 → google.protobuf.FeatureSet.FieldPresence
  | 0 => google.protobuf.FeatureSet.FieldPresence.FIELD_PRESENCE_UNKNOWN
  | 1 => google.protobuf.FeatureSet.FieldPresence.EXPLICIT
  | 2 => google.protobuf.FeatureSet.FieldPresence.IMPLICIT
  | 3 => google.protobuf.FeatureSet.FieldPresence.LEGACY_REQUIRED
  | raw => google.protobuf.FeatureSet.FieldPresence.«Unknown.Value» raw

partial def google.protobuf.FeatureSet.FieldPresence.isKnown : google.protobuf.FeatureSet.FieldPresence → _root_.Bool
  | google.protobuf.FeatureSet.FieldPresence.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FeatureSet.FieldPresence.builder : google.protobuf.FeatureSet.FieldPresence → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FeatureSet.FieldPresence.toInt32 val)

partial def google.protobuf.FeatureSet.FieldPresence.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSet.FieldPresence) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FeatureSet.FieldPresence.fromInt32

partial def google.protobuf.FeatureSet.FieldPresence.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.FieldPresence) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.FieldPresence.fromInt32

partial def google.protobuf.FeatureSet.FieldPresence.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.FieldPresence) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.FieldPresence.fromInt32

end

inductive google.protobuf.FeatureSet.EnumType where
  | ENUM_TYPE_UNKNOWN
  | OPEN
  | CLOSED
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FeatureSet.EnumType.«Default.Value» : google.protobuf.FeatureSet.EnumType :=
  google.protobuf.FeatureSet.EnumType.ENUM_TYPE_UNKNOWN

end

mutual

instance google.protobuf.FeatureSet.EnumType.instInhabited? : _root_.Inhabited google.protobuf.FeatureSet.EnumType :=
  ⟨google.protobuf.FeatureSet.EnumType.ENUM_TYPE_UNKNOWN⟩

end

mutual

partial def google.protobuf.FeatureSet.EnumType.toInt32 : google.protobuf.FeatureSet.EnumType → _root_.Int32
  | google.protobuf.FeatureSet.EnumType.ENUM_TYPE_UNKNOWN => 0
  | google.protobuf.FeatureSet.EnumType.OPEN => 1
  | google.protobuf.FeatureSet.EnumType.CLOSED => 2
  | google.protobuf.FeatureSet.EnumType.«Unknown.Value» raw => raw

partial def google.protobuf.FeatureSet.EnumType.fromInt32 : _root_.Int32 → google.protobuf.FeatureSet.EnumType
  | 0 => google.protobuf.FeatureSet.EnumType.ENUM_TYPE_UNKNOWN
  | 1 => google.protobuf.FeatureSet.EnumType.OPEN
  | 2 => google.protobuf.FeatureSet.EnumType.CLOSED
  | raw => google.protobuf.FeatureSet.EnumType.«Unknown.Value» raw

partial def google.protobuf.FeatureSet.EnumType.isKnown : google.protobuf.FeatureSet.EnumType → _root_.Bool
  | google.protobuf.FeatureSet.EnumType.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FeatureSet.EnumType.builder : google.protobuf.FeatureSet.EnumType → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FeatureSet.EnumType.toInt32 val)

partial def google.protobuf.FeatureSet.EnumType.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSet.EnumType) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FeatureSet.EnumType.fromInt32

partial def google.protobuf.FeatureSet.EnumType.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.EnumType) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.EnumType.fromInt32

partial def google.protobuf.FeatureSet.EnumType.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.EnumType) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.EnumType.fromInt32

end

inductive google.protobuf.FeatureSet.RepeatedFieldEncoding where
  | REPEATED_FIELD_ENCODING_UNKNOWN
  | PACKED
  | EXPANDED
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FeatureSet.RepeatedFieldEncoding.«Default.Value» : google.protobuf.FeatureSet.RepeatedFieldEncoding :=
  google.protobuf.FeatureSet.RepeatedFieldEncoding.REPEATED_FIELD_ENCODING_UNKNOWN

end

mutual

instance google.protobuf.FeatureSet.RepeatedFieldEncoding.instInhabited? : _root_.Inhabited google.protobuf.FeatureSet.RepeatedFieldEncoding :=
  ⟨google.protobuf.FeatureSet.RepeatedFieldEncoding.REPEATED_FIELD_ENCODING_UNKNOWN⟩

end

mutual

partial def google.protobuf.FeatureSet.RepeatedFieldEncoding.toInt32 : google.protobuf.FeatureSet.RepeatedFieldEncoding → _root_.Int32
  | google.protobuf.FeatureSet.RepeatedFieldEncoding.REPEATED_FIELD_ENCODING_UNKNOWN => 0
  | google.protobuf.FeatureSet.RepeatedFieldEncoding.PACKED => 1
  | google.protobuf.FeatureSet.RepeatedFieldEncoding.EXPANDED => 2
  | google.protobuf.FeatureSet.RepeatedFieldEncoding.«Unknown.Value» raw => raw

partial def google.protobuf.FeatureSet.RepeatedFieldEncoding.fromInt32 : _root_.Int32 → google.protobuf.FeatureSet.RepeatedFieldEncoding
  | 0 => google.protobuf.FeatureSet.RepeatedFieldEncoding.REPEATED_FIELD_ENCODING_UNKNOWN
  | 1 => google.protobuf.FeatureSet.RepeatedFieldEncoding.PACKED
  | 2 => google.protobuf.FeatureSet.RepeatedFieldEncoding.EXPANDED
  | raw => google.protobuf.FeatureSet.RepeatedFieldEncoding.«Unknown.Value» raw

partial def google.protobuf.FeatureSet.RepeatedFieldEncoding.isKnown : google.protobuf.FeatureSet.RepeatedFieldEncoding → _root_.Bool
  | google.protobuf.FeatureSet.RepeatedFieldEncoding.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FeatureSet.RepeatedFieldEncoding.builder : google.protobuf.FeatureSet.RepeatedFieldEncoding → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FeatureSet.RepeatedFieldEncoding.toInt32 val)

partial def google.protobuf.FeatureSet.RepeatedFieldEncoding.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSet.RepeatedFieldEncoding) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FeatureSet.RepeatedFieldEncoding.fromInt32

partial def google.protobuf.FeatureSet.RepeatedFieldEncoding.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.RepeatedFieldEncoding) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.RepeatedFieldEncoding.fromInt32

partial def google.protobuf.FeatureSet.RepeatedFieldEncoding.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.RepeatedFieldEncoding) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.RepeatedFieldEncoding.fromInt32

end

inductive google.protobuf.FeatureSet.Utf8Validation where
  | UTF8_VALIDATION_UNKNOWN
  | VERIFY
  | NONE
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FeatureSet.Utf8Validation.«Default.Value» : google.protobuf.FeatureSet.Utf8Validation :=
  google.protobuf.FeatureSet.Utf8Validation.UTF8_VALIDATION_UNKNOWN

end

mutual

instance google.protobuf.FeatureSet.Utf8Validation.instInhabited? : _root_.Inhabited google.protobuf.FeatureSet.Utf8Validation :=
  ⟨google.protobuf.FeatureSet.Utf8Validation.UTF8_VALIDATION_UNKNOWN⟩

end

mutual

partial def google.protobuf.FeatureSet.Utf8Validation.toInt32 : google.protobuf.FeatureSet.Utf8Validation → _root_.Int32
  | google.protobuf.FeatureSet.Utf8Validation.UTF8_VALIDATION_UNKNOWN => 0
  | google.protobuf.FeatureSet.Utf8Validation.VERIFY => 2
  | google.protobuf.FeatureSet.Utf8Validation.NONE => 3
  | google.protobuf.FeatureSet.Utf8Validation.«Unknown.Value» raw => raw

partial def google.protobuf.FeatureSet.Utf8Validation.fromInt32 : _root_.Int32 → google.protobuf.FeatureSet.Utf8Validation
  | 0 => google.protobuf.FeatureSet.Utf8Validation.UTF8_VALIDATION_UNKNOWN
  | 2 => google.protobuf.FeatureSet.Utf8Validation.VERIFY
  | 3 => google.protobuf.FeatureSet.Utf8Validation.NONE
  | raw => google.protobuf.FeatureSet.Utf8Validation.«Unknown.Value» raw

partial def google.protobuf.FeatureSet.Utf8Validation.isKnown : google.protobuf.FeatureSet.Utf8Validation → _root_.Bool
  | google.protobuf.FeatureSet.Utf8Validation.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FeatureSet.Utf8Validation.builder : google.protobuf.FeatureSet.Utf8Validation → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FeatureSet.Utf8Validation.toInt32 val)

partial def google.protobuf.FeatureSet.Utf8Validation.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSet.Utf8Validation) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FeatureSet.Utf8Validation.fromInt32

partial def google.protobuf.FeatureSet.Utf8Validation.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.Utf8Validation) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.Utf8Validation.fromInt32

partial def google.protobuf.FeatureSet.Utf8Validation.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.Utf8Validation) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.Utf8Validation.fromInt32

end

inductive google.protobuf.FeatureSet.MessageEncoding where
  | MESSAGE_ENCODING_UNKNOWN
  | LENGTH_PREFIXED
  | DELIMITED
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FeatureSet.MessageEncoding.«Default.Value» : google.protobuf.FeatureSet.MessageEncoding :=
  google.protobuf.FeatureSet.MessageEncoding.MESSAGE_ENCODING_UNKNOWN

end

mutual

instance google.protobuf.FeatureSet.MessageEncoding.instInhabited? : _root_.Inhabited google.protobuf.FeatureSet.MessageEncoding :=
  ⟨google.protobuf.FeatureSet.MessageEncoding.MESSAGE_ENCODING_UNKNOWN⟩

end

mutual

partial def google.protobuf.FeatureSet.MessageEncoding.toInt32 : google.protobuf.FeatureSet.MessageEncoding → _root_.Int32
  | google.protobuf.FeatureSet.MessageEncoding.MESSAGE_ENCODING_UNKNOWN => 0
  | google.protobuf.FeatureSet.MessageEncoding.LENGTH_PREFIXED => 1
  | google.protobuf.FeatureSet.MessageEncoding.DELIMITED => 2
  | google.protobuf.FeatureSet.MessageEncoding.«Unknown.Value» raw => raw

partial def google.protobuf.FeatureSet.MessageEncoding.fromInt32 : _root_.Int32 → google.protobuf.FeatureSet.MessageEncoding
  | 0 => google.protobuf.FeatureSet.MessageEncoding.MESSAGE_ENCODING_UNKNOWN
  | 1 => google.protobuf.FeatureSet.MessageEncoding.LENGTH_PREFIXED
  | 2 => google.protobuf.FeatureSet.MessageEncoding.DELIMITED
  | raw => google.protobuf.FeatureSet.MessageEncoding.«Unknown.Value» raw

partial def google.protobuf.FeatureSet.MessageEncoding.isKnown : google.protobuf.FeatureSet.MessageEncoding → _root_.Bool
  | google.protobuf.FeatureSet.MessageEncoding.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FeatureSet.MessageEncoding.builder : google.protobuf.FeatureSet.MessageEncoding → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FeatureSet.MessageEncoding.toInt32 val)

partial def google.protobuf.FeatureSet.MessageEncoding.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSet.MessageEncoding) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FeatureSet.MessageEncoding.fromInt32

partial def google.protobuf.FeatureSet.MessageEncoding.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.MessageEncoding) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.MessageEncoding.fromInt32

partial def google.protobuf.FeatureSet.MessageEncoding.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.MessageEncoding) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.MessageEncoding.fromInt32

end

inductive google.protobuf.FeatureSet.JsonFormat where
  | JSON_FORMAT_UNKNOWN
  | ALLOW
  | LEGACY_BEST_EFFORT
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FeatureSet.JsonFormat.«Default.Value» : google.protobuf.FeatureSet.JsonFormat :=
  google.protobuf.FeatureSet.JsonFormat.JSON_FORMAT_UNKNOWN

end

mutual

instance google.protobuf.FeatureSet.JsonFormat.instInhabited? : _root_.Inhabited google.protobuf.FeatureSet.JsonFormat :=
  ⟨google.protobuf.FeatureSet.JsonFormat.JSON_FORMAT_UNKNOWN⟩

end

mutual

partial def google.protobuf.FeatureSet.JsonFormat.toInt32 : google.protobuf.FeatureSet.JsonFormat → _root_.Int32
  | google.protobuf.FeatureSet.JsonFormat.JSON_FORMAT_UNKNOWN => 0
  | google.protobuf.FeatureSet.JsonFormat.ALLOW => 1
  | google.protobuf.FeatureSet.JsonFormat.LEGACY_BEST_EFFORT => 2
  | google.protobuf.FeatureSet.JsonFormat.«Unknown.Value» raw => raw

partial def google.protobuf.FeatureSet.JsonFormat.fromInt32 : _root_.Int32 → google.protobuf.FeatureSet.JsonFormat
  | 0 => google.protobuf.FeatureSet.JsonFormat.JSON_FORMAT_UNKNOWN
  | 1 => google.protobuf.FeatureSet.JsonFormat.ALLOW
  | 2 => google.protobuf.FeatureSet.JsonFormat.LEGACY_BEST_EFFORT
  | raw => google.protobuf.FeatureSet.JsonFormat.«Unknown.Value» raw

partial def google.protobuf.FeatureSet.JsonFormat.isKnown : google.protobuf.FeatureSet.JsonFormat → _root_.Bool
  | google.protobuf.FeatureSet.JsonFormat.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FeatureSet.JsonFormat.builder : google.protobuf.FeatureSet.JsonFormat → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FeatureSet.JsonFormat.toInt32 val)

partial def google.protobuf.FeatureSet.JsonFormat.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSet.JsonFormat) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FeatureSet.JsonFormat.fromInt32

partial def google.protobuf.FeatureSet.JsonFormat.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.JsonFormat) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.JsonFormat.fromInt32

partial def google.protobuf.FeatureSet.JsonFormat.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.JsonFormat) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.JsonFormat.fromInt32

end

inductive google.protobuf.FeatureSet.EnforceNamingStyle where
  | ENFORCE_NAMING_STYLE_UNKNOWN
  | STYLE2024
  | STYLE_LEGACY
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FeatureSet.EnforceNamingStyle.«Default.Value» : google.protobuf.FeatureSet.EnforceNamingStyle :=
  google.protobuf.FeatureSet.EnforceNamingStyle.ENFORCE_NAMING_STYLE_UNKNOWN

end

mutual

instance google.protobuf.FeatureSet.EnforceNamingStyle.instInhabited? : _root_.Inhabited google.protobuf.FeatureSet.EnforceNamingStyle :=
  ⟨google.protobuf.FeatureSet.EnforceNamingStyle.ENFORCE_NAMING_STYLE_UNKNOWN⟩

end

mutual

partial def google.protobuf.FeatureSet.EnforceNamingStyle.toInt32 : google.protobuf.FeatureSet.EnforceNamingStyle → _root_.Int32
  | google.protobuf.FeatureSet.EnforceNamingStyle.ENFORCE_NAMING_STYLE_UNKNOWN => 0
  | google.protobuf.FeatureSet.EnforceNamingStyle.STYLE2024 => 1
  | google.protobuf.FeatureSet.EnforceNamingStyle.STYLE_LEGACY => 2
  | google.protobuf.FeatureSet.EnforceNamingStyle.«Unknown.Value» raw => raw

partial def google.protobuf.FeatureSet.EnforceNamingStyle.fromInt32 : _root_.Int32 → google.protobuf.FeatureSet.EnforceNamingStyle
  | 0 => google.protobuf.FeatureSet.EnforceNamingStyle.ENFORCE_NAMING_STYLE_UNKNOWN
  | 1 => google.protobuf.FeatureSet.EnforceNamingStyle.STYLE2024
  | 2 => google.protobuf.FeatureSet.EnforceNamingStyle.STYLE_LEGACY
  | raw => google.protobuf.FeatureSet.EnforceNamingStyle.«Unknown.Value» raw

partial def google.protobuf.FeatureSet.EnforceNamingStyle.isKnown : google.protobuf.FeatureSet.EnforceNamingStyle → _root_.Bool
  | google.protobuf.FeatureSet.EnforceNamingStyle.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FeatureSet.EnforceNamingStyle.builder : google.protobuf.FeatureSet.EnforceNamingStyle → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FeatureSet.EnforceNamingStyle.toInt32 val)

partial def google.protobuf.FeatureSet.EnforceNamingStyle.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSet.EnforceNamingStyle) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FeatureSet.EnforceNamingStyle.fromInt32

partial def google.protobuf.FeatureSet.EnforceNamingStyle.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.EnforceNamingStyle) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.EnforceNamingStyle.fromInt32

partial def google.protobuf.FeatureSet.EnforceNamingStyle.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.EnforceNamingStyle) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.EnforceNamingStyle.fromInt32

end

inductive google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility where
  | DEFAULT_SYMBOL_VISIBILITY_UNKNOWN
  | EXPORT_ALL
  | EXPORT_TOP_LEVEL
  | LOCAL_ALL
  | STRICT
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.«Default.Value» : google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility :=
  google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.DEFAULT_SYMBOL_VISIBILITY_UNKNOWN

end

mutual

instance google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.instInhabited? : _root_.Inhabited google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility :=
  ⟨google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.DEFAULT_SYMBOL_VISIBILITY_UNKNOWN⟩

end

mutual

partial def google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.toInt32 : google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility → _root_.Int32
  | google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.DEFAULT_SYMBOL_VISIBILITY_UNKNOWN => 0
  | google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.EXPORT_ALL => 1
  | google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.EXPORT_TOP_LEVEL => 2
  | google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.LOCAL_ALL => 3
  | google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.STRICT => 4
  | google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.«Unknown.Value» raw => raw

partial def google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.fromInt32 : _root_.Int32 → google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility
  | 0 => google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.DEFAULT_SYMBOL_VISIBILITY_UNKNOWN
  | 1 => google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.EXPORT_ALL
  | 2 => google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.EXPORT_TOP_LEVEL
  | 3 => google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.LOCAL_ALL
  | 4 => google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.STRICT
  | raw => google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.«Unknown.Value» raw

partial def google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.isKnown : google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility → _root_.Bool
  | google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.builder : google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.toInt32 val)

partial def google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.fromInt32

partial def google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.fromInt32

partial def google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.fromInt32

end

inductive google.protobuf.GeneratedCodeInfo.Annotation.Semantic where
  | NONE
  | SET
  | ALIAS
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.GeneratedCodeInfo.Annotation.Semantic.«Default.Value» : google.protobuf.GeneratedCodeInfo.Annotation.Semantic :=
  google.protobuf.GeneratedCodeInfo.Annotation.Semantic.NONE

end

mutual

instance google.protobuf.GeneratedCodeInfo.Annotation.Semantic.instInhabited? : _root_.Inhabited google.protobuf.GeneratedCodeInfo.Annotation.Semantic :=
  ⟨google.protobuf.GeneratedCodeInfo.Annotation.Semantic.NONE⟩

end

mutual

partial def google.protobuf.GeneratedCodeInfo.Annotation.Semantic.toInt32 : google.protobuf.GeneratedCodeInfo.Annotation.Semantic → _root_.Int32
  | google.protobuf.GeneratedCodeInfo.Annotation.Semantic.NONE => 0
  | google.protobuf.GeneratedCodeInfo.Annotation.Semantic.SET => 1
  | google.protobuf.GeneratedCodeInfo.Annotation.Semantic.ALIAS => 2
  | google.protobuf.GeneratedCodeInfo.Annotation.Semantic.«Unknown.Value» raw => raw

partial def google.protobuf.GeneratedCodeInfo.Annotation.Semantic.fromInt32 : _root_.Int32 → google.protobuf.GeneratedCodeInfo.Annotation.Semantic
  | 0 => google.protobuf.GeneratedCodeInfo.Annotation.Semantic.NONE
  | 1 => google.protobuf.GeneratedCodeInfo.Annotation.Semantic.SET
  | 2 => google.protobuf.GeneratedCodeInfo.Annotation.Semantic.ALIAS
  | raw => google.protobuf.GeneratedCodeInfo.Annotation.Semantic.«Unknown.Value» raw

partial def google.protobuf.GeneratedCodeInfo.Annotation.Semantic.isKnown : google.protobuf.GeneratedCodeInfo.Annotation.Semantic → _root_.Bool
  | google.protobuf.GeneratedCodeInfo.Annotation.Semantic.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.GeneratedCodeInfo.Annotation.Semantic.builder : google.protobuf.GeneratedCodeInfo.Annotation.Semantic → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.GeneratedCodeInfo.Annotation.Semantic.toInt32 val)

partial def google.protobuf.GeneratedCodeInfo.Annotation.Semantic.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.GeneratedCodeInfo.Annotation.Semantic) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.GeneratedCodeInfo.Annotation.Semantic.fromInt32

partial def google.protobuf.GeneratedCodeInfo.Annotation.Semantic.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.GeneratedCodeInfo.Annotation.Semantic) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.GeneratedCodeInfo.Annotation.Semantic.fromInt32

partial def google.protobuf.GeneratedCodeInfo.Annotation.Semantic.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.GeneratedCodeInfo.Annotation.Semantic) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.GeneratedCodeInfo.Annotation.Semantic.fromInt32

end

structure google.protobuf.FieldOptions.EditionDefault where
  edition : _root_.Option google.protobuf.Edition := _root_.Option.none
  value : _root_.Option _root_.String := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.FieldOptions.EditionDefault.«Default.Value» : google.protobuf.FieldOptions.EditionDefault :=
  {
    edition := _root_.Option.none
    value := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.FieldOptions.EditionDefault.instInhabited? : _root_.Inhabited google.protobuf.FieldOptions.EditionDefault :=
  ⟨google.protobuf.FieldOptions.EditionDefault.«Default.Value»⟩

end

mutual

partial def google.protobuf.FieldOptions.EditionDefault.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FieldOptions.EditionDefault → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 2
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM google.protobuf.Edition.builder val.edition) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.value) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.FieldOptions.EditionDefault.toMessage : google.protobuf.FieldOptions.EditionDefault → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.FieldOptions.EditionDefault.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FieldOptions.EditionDefault.builder : google.protobuf.FieldOptions.EditionDefault → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.FieldOptions.EditionDefault.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.FieldOptions.EditionDefault.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.FieldOptions.EditionDefault) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions.EditionDefault := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.FieldOptions.EditionDefault × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.FieldOptions.EditionDefault × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.Edition.decoder? recordMsg 3
        return ({ st with edition := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 2
        return ({ st with value := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.FieldOptions.EditionDefault.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions.EditionDefault := fun options depth =>
  google.protobuf.FieldOptions.EditionDefault.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.FieldOptions.EditionDefault.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions.EditionDefault :=
  google.protobuf.FieldOptions.EditionDefault.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FieldOptions.EditionDefault.merge : google.protobuf.FieldOptions.EditionDefault → google.protobuf.FieldOptions.EditionDefault → google.protobuf.FieldOptions.EditionDefault := fun a b =>
  {
    edition := b.edition <|> a.edition
    value := b.value <|> a.value
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.FieldOptions.EditionDefault.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldOptions.EditionDefault) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FieldOptions.EditionDefault.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.FieldOptions.EditionDefault.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldOptions.EditionDefault) :=
  google.protobuf.FieldOptions.EditionDefault.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FieldOptions.EditionDefault.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions.EditionDefault) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.FieldOptions.EditionDefault.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.FieldOptions.EditionDefault.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions.EditionDefault) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.FieldOptions.EditionDefault.fromMessage

partial def google.protobuf.FieldOptions.EditionDefault.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.FieldOptions.EditionDefault → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.FieldOptions.EditionDefault.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.FieldOptions.EditionDefault.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FieldOptions.EditionDefault → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.FieldOptions.EditionDefault.toMessageWithOptions options x))

partial def google.protobuf.FieldOptions.EditionDefault.encode : google.protobuf.FieldOptions.EditionDefault → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.FieldOptions.EditionDefault.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FieldOptions.EditionDefault.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions.EditionDefault := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.FieldOptions.EditionDefault.fromMessageWithOptions options 0 msg

partial def google.protobuf.FieldOptions.EditionDefault.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions.EditionDefault :=
  google.protobuf.FieldOptions.EditionDefault.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.FieldOptions.EditionDefault.editionD (m : google.protobuf.FieldOptions.EditionDefault) : google.protobuf.Edition :=
  m.edition.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.EditionDefault.valueD (m : google.protobuf.FieldOptions.EditionDefault) : _root_.String :=
  m.value.getD _root_.Inhabited.default

end

def google.protobuf.FieldOptions.EditionDefault.has_edition (m : google.protobuf.FieldOptions.EditionDefault) : _root_.Bool :=
  m.edition.isSome

def google.protobuf.FieldOptions.EditionDefault.has_value (m : google.protobuf.FieldOptions.EditionDefault) : _root_.Bool :=
  m.value.isSome

structure google.protobuf.FeatureSet where
  field_presence : _root_.Option google.protobuf.FeatureSet.FieldPresence := _root_.Option.none
  enum_type : _root_.Option google.protobuf.FeatureSet.EnumType := _root_.Option.none
  repeated_field_encoding : _root_.Option google.protobuf.FeatureSet.RepeatedFieldEncoding := _root_.Option.none
  utf8_validation : _root_.Option google.protobuf.FeatureSet.Utf8Validation := _root_.Option.none
  message_encoding : _root_.Option google.protobuf.FeatureSet.MessageEncoding := _root_.Option.none
  json_format : _root_.Option google.protobuf.FeatureSet.JsonFormat := _root_.Option.none
  enforce_naming_style : _root_.Option google.protobuf.FeatureSet.EnforceNamingStyle := _root_.Option.none
  default_symbol_visibility : _root_.Option google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.FeatureSet.«Default.Value» : google.protobuf.FeatureSet :=
  {
    field_presence := _root_.Option.none
    enum_type := _root_.Option.none
    repeated_field_encoding := _root_.Option.none
    utf8_validation := _root_.Option.none
    message_encoding := _root_.Option.none
    json_format := _root_.Option.none
    enforce_naming_style := _root_.Option.none
    default_symbol_visibility := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.FeatureSet.instInhabited? : _root_.Inhabited google.protobuf.FeatureSet :=
  ⟨google.protobuf.FeatureSet.«Default.Value»⟩

end

mutual

partial def google.protobuf.FeatureSet.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FeatureSet → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 8
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM google.protobuf.FeatureSet.FieldPresence.builder val.field_presence) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM google.protobuf.FeatureSet.EnumType.builder val.enum_type) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM google.protobuf.FeatureSet.RepeatedFieldEncoding.builder val.repeated_field_encoding) msg
  let msg ← Protobuf.Encoding.Generated.setOption 4 (_root_.Option.mapM google.protobuf.FeatureSet.Utf8Validation.builder val.utf8_validation) msg
  let msg ← Protobuf.Encoding.Generated.setOption 5 (_root_.Option.mapM google.protobuf.FeatureSet.MessageEncoding.builder val.message_encoding) msg
  let msg ← Protobuf.Encoding.Generated.setOption 6 (_root_.Option.mapM google.protobuf.FeatureSet.JsonFormat.builder val.json_format) msg
  let msg ← Protobuf.Encoding.Generated.setOption 7 (_root_.Option.mapM google.protobuf.FeatureSet.EnforceNamingStyle.builder val.enforce_naming_style) msg
  let msg ← Protobuf.Encoding.Generated.setOption 8 (_root_.Option.mapM google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.builder val.default_symbol_visibility) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.FeatureSet.toMessage : google.protobuf.FeatureSet → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.FeatureSet.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FeatureSet.builder : google.protobuf.FeatureSet → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.FeatureSet.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.FeatureSet.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.FeatureSet) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSet := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.FeatureSet × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.FeatureSet × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FeatureSet.FieldPresence.decoder? recordMsg 1
        return ({ st with field_presence := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FeatureSet.EnumType.decoder? recordMsg 2
        return ({ st with enum_type := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FeatureSet.RepeatedFieldEncoding.decoder? recordMsg 3
        return ({ st with repeated_field_encoding := value? }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FeatureSet.Utf8Validation.decoder? recordMsg 4
        return ({ st with utf8_validation := value? }, seen)) unknown
    else if r.fieldNum == 5 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FeatureSet.MessageEncoding.decoder? recordMsg 5
        return ({ st with message_encoding := value? }, seen)) unknown
    else if r.fieldNum == 6 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FeatureSet.JsonFormat.decoder? recordMsg 6
        return ({ st with json_format := value? }, seen)) unknown
    else if r.fieldNum == 7 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FeatureSet.EnforceNamingStyle.decoder? recordMsg 7
        return ({ st with enforce_naming_style := value? }, seen)) unknown
    else if r.fieldNum == 8 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility.decoder? recordMsg 8
        return ({ st with default_symbol_visibility := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.FeatureSet.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSet := fun options depth =>
  google.protobuf.FeatureSet.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.FeatureSet.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSet :=
  google.protobuf.FeatureSet.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FeatureSet.merge : google.protobuf.FeatureSet → google.protobuf.FeatureSet → google.protobuf.FeatureSet := fun a b =>
  {
    field_presence := b.field_presence <|> a.field_presence
    enum_type := b.enum_type <|> a.enum_type
    repeated_field_encoding := b.repeated_field_encoding <|> a.repeated_field_encoding
    utf8_validation := b.utf8_validation <|> a.utf8_validation
    message_encoding := b.message_encoding <|> a.message_encoding
    json_format := b.json_format <|> a.json_format
    enforce_naming_style := b.enforce_naming_style <|> a.enforce_naming_style
    default_symbol_visibility := b.default_symbol_visibility <|> a.default_symbol_visibility
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.FeatureSet.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSet) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSet.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.FeatureSet.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSet) :=
  google.protobuf.FeatureSet.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FeatureSet.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.FeatureSet.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.FeatureSet.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.FeatureSet.fromMessage

partial def google.protobuf.FeatureSet.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.FeatureSet → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.FeatureSet.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.FeatureSet.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FeatureSet → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.FeatureSet.toMessageWithOptions options x))

partial def google.protobuf.FeatureSet.encode : google.protobuf.FeatureSet → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.FeatureSet.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FeatureSet.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSet := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.FeatureSet.fromMessageWithOptions options 0 msg

partial def google.protobuf.FeatureSet.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSet :=
  google.protobuf.FeatureSet.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.FeatureSet.field_presenceD (m : google.protobuf.FeatureSet) : google.protobuf.FeatureSet.FieldPresence :=
  m.field_presence.getD _root_.Inhabited.default

partial def google.protobuf.FeatureSet.enum_typeD (m : google.protobuf.FeatureSet) : google.protobuf.FeatureSet.EnumType :=
  m.enum_type.getD _root_.Inhabited.default

partial def google.protobuf.FeatureSet.repeated_field_encodingD (m : google.protobuf.FeatureSet) : google.protobuf.FeatureSet.RepeatedFieldEncoding :=
  m.repeated_field_encoding.getD _root_.Inhabited.default

partial def google.protobuf.FeatureSet.utf8_validationD (m : google.protobuf.FeatureSet) : google.protobuf.FeatureSet.Utf8Validation :=
  m.utf8_validation.getD _root_.Inhabited.default

partial def google.protobuf.FeatureSet.message_encodingD (m : google.protobuf.FeatureSet) : google.protobuf.FeatureSet.MessageEncoding :=
  m.message_encoding.getD _root_.Inhabited.default

partial def google.protobuf.FeatureSet.json_formatD (m : google.protobuf.FeatureSet) : google.protobuf.FeatureSet.JsonFormat :=
  m.json_format.getD _root_.Inhabited.default

partial def google.protobuf.FeatureSet.enforce_naming_styleD (m : google.protobuf.FeatureSet) : google.protobuf.FeatureSet.EnforceNamingStyle :=
  m.enforce_naming_style.getD _root_.Inhabited.default

partial def google.protobuf.FeatureSet.default_symbol_visibilityD (m : google.protobuf.FeatureSet) : google.protobuf.FeatureSet.VisibilityFeature.DefaultSymbolVisibility :=
  m.default_symbol_visibility.getD _root_.Inhabited.default

end

def google.protobuf.FeatureSet.has_field_presence (m : google.protobuf.FeatureSet) : _root_.Bool :=
  m.field_presence.isSome

def google.protobuf.FeatureSet.has_enum_type (m : google.protobuf.FeatureSet) : _root_.Bool :=
  m.enum_type.isSome

def google.protobuf.FeatureSet.has_repeated_field_encoding (m : google.protobuf.FeatureSet) : _root_.Bool :=
  m.repeated_field_encoding.isSome

def google.protobuf.FeatureSet.has_utf8_validation (m : google.protobuf.FeatureSet) : _root_.Bool :=
  m.utf8_validation.isSome

def google.protobuf.FeatureSet.has_message_encoding (m : google.protobuf.FeatureSet) : _root_.Bool :=
  m.message_encoding.isSome

def google.protobuf.FeatureSet.has_json_format (m : google.protobuf.FeatureSet) : _root_.Bool :=
  m.json_format.isSome

def google.protobuf.FeatureSet.has_enforce_naming_style (m : google.protobuf.FeatureSet) : _root_.Bool :=
  m.enforce_naming_style.isSome

def google.protobuf.FeatureSet.has_default_symbol_visibility (m : google.protobuf.FeatureSet) : _root_.Bool :=
  m.default_symbol_visibility.isSome

structure google.protobuf.FieldOptions.FeatureSupport where
  edition_introduced : _root_.Option google.protobuf.Edition := _root_.Option.none
  edition_deprecated : _root_.Option google.protobuf.Edition := _root_.Option.none
  deprecation_warning : _root_.Option _root_.String := _root_.Option.none
  edition_removed : _root_.Option google.protobuf.Edition := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.FieldOptions.FeatureSupport.«Default.Value» : google.protobuf.FieldOptions.FeatureSupport :=
  {
    edition_introduced := _root_.Option.none
    edition_deprecated := _root_.Option.none
    deprecation_warning := _root_.Option.none
    edition_removed := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.FieldOptions.FeatureSupport.instInhabited? : _root_.Inhabited google.protobuf.FieldOptions.FeatureSupport :=
  ⟨google.protobuf.FieldOptions.FeatureSupport.«Default.Value»⟩

end

mutual

partial def google.protobuf.FieldOptions.FeatureSupport.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FieldOptions.FeatureSupport → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 4
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM google.protobuf.Edition.builder val.edition_introduced) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM google.protobuf.Edition.builder val.edition_deprecated) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.deprecation_warning) msg
  let msg ← Protobuf.Encoding.Generated.setOption 4 (_root_.Option.mapM google.protobuf.Edition.builder val.edition_removed) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.FieldOptions.FeatureSupport.toMessage : google.protobuf.FieldOptions.FeatureSupport → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.FieldOptions.FeatureSupport.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FieldOptions.FeatureSupport.builder : google.protobuf.FieldOptions.FeatureSupport → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.FieldOptions.FeatureSupport.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.FieldOptions.FeatureSupport.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.FieldOptions.FeatureSupport) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions.FeatureSupport := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.FieldOptions.FeatureSupport × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.FieldOptions.FeatureSupport × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.Edition.decoder? recordMsg 1
        return ({ st with edition_introduced := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.Edition.decoder? recordMsg 2
        return ({ st with edition_deprecated := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 3
        return ({ st with deprecation_warning := value? }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.Edition.decoder? recordMsg 4
        return ({ st with edition_removed := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.FieldOptions.FeatureSupport.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions.FeatureSupport := fun options depth =>
  google.protobuf.FieldOptions.FeatureSupport.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.FieldOptions.FeatureSupport.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions.FeatureSupport :=
  google.protobuf.FieldOptions.FeatureSupport.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FieldOptions.FeatureSupport.merge : google.protobuf.FieldOptions.FeatureSupport → google.protobuf.FieldOptions.FeatureSupport → google.protobuf.FieldOptions.FeatureSupport := fun a b =>
  {
    edition_introduced := b.edition_introduced <|> a.edition_introduced
    edition_deprecated := b.edition_deprecated <|> a.edition_deprecated
    deprecation_warning := b.deprecation_warning <|> a.deprecation_warning
    edition_removed := b.edition_removed <|> a.edition_removed
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.FieldOptions.FeatureSupport.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldOptions.FeatureSupport) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FieldOptions.FeatureSupport.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.FieldOptions.FeatureSupport.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldOptions.FeatureSupport) :=
  google.protobuf.FieldOptions.FeatureSupport.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FieldOptions.FeatureSupport.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions.FeatureSupport) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.FieldOptions.FeatureSupport.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.FieldOptions.FeatureSupport.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions.FeatureSupport) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.FieldOptions.FeatureSupport.fromMessage

partial def google.protobuf.FieldOptions.FeatureSupport.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.FieldOptions.FeatureSupport → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.FieldOptions.FeatureSupport.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.FieldOptions.FeatureSupport.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FieldOptions.FeatureSupport → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.FieldOptions.FeatureSupport.toMessageWithOptions options x))

partial def google.protobuf.FieldOptions.FeatureSupport.encode : google.protobuf.FieldOptions.FeatureSupport → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.FieldOptions.FeatureSupport.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FieldOptions.FeatureSupport.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions.FeatureSupport := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.FieldOptions.FeatureSupport.fromMessageWithOptions options 0 msg

partial def google.protobuf.FieldOptions.FeatureSupport.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions.FeatureSupport :=
  google.protobuf.FieldOptions.FeatureSupport.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.FieldOptions.FeatureSupport.edition_introducedD (m : google.protobuf.FieldOptions.FeatureSupport) : google.protobuf.Edition :=
  m.edition_introduced.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.FeatureSupport.edition_deprecatedD (m : google.protobuf.FieldOptions.FeatureSupport) : google.protobuf.Edition :=
  m.edition_deprecated.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.FeatureSupport.deprecation_warningD (m : google.protobuf.FieldOptions.FeatureSupport) : _root_.String :=
  m.deprecation_warning.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.FeatureSupport.edition_removedD (m : google.protobuf.FieldOptions.FeatureSupport) : google.protobuf.Edition :=
  m.edition_removed.getD _root_.Inhabited.default

end

def google.protobuf.FieldOptions.FeatureSupport.has_edition_introduced (m : google.protobuf.FieldOptions.FeatureSupport) : _root_.Bool :=
  m.edition_introduced.isSome

def google.protobuf.FieldOptions.FeatureSupport.has_edition_deprecated (m : google.protobuf.FieldOptions.FeatureSupport) : _root_.Bool :=
  m.edition_deprecated.isSome

def google.protobuf.FieldOptions.FeatureSupport.has_deprecation_warning (m : google.protobuf.FieldOptions.FeatureSupport) : _root_.Bool :=
  m.deprecation_warning.isSome

def google.protobuf.FieldOptions.FeatureSupport.has_edition_removed (m : google.protobuf.FieldOptions.FeatureSupport) : _root_.Bool :=
  m.edition_removed.isSome

structure google.protobuf.UninterpretedOption.NamePart where
  name_part : _root_.String := ""
  is_extension : _root_.Bool := _root_.Bool.false
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.UninterpretedOption.NamePart.«Default.Value» : google.protobuf.UninterpretedOption.NamePart :=
  {
    name_part := _root_.Inhabited.default
    is_extension := _root_.Inhabited.default
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.UninterpretedOption.NamePart.instInhabited? : _root_.Inhabited google.protobuf.UninterpretedOption.NamePart :=
  ⟨google.protobuf.UninterpretedOption.NamePart.«Default.Value»⟩

end

mutual

partial def google.protobuf.UninterpretedOption.NamePart.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.UninterpretedOption.NamePart → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 2
  let msg ← Protobuf.Encoding.Generated.set 1 (Protobuf.Encoding.ProtoVal.ofString val.name_part) msg
  let msg ← Protobuf.Encoding.Generated.set 2 (Protobuf.Encoding.ProtoVal.ofBool val.is_extension) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.UninterpretedOption.NamePart.toMessage : google.protobuf.UninterpretedOption.NamePart → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.UninterpretedOption.NamePart.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.UninterpretedOption.NamePart.builder : google.protobuf.UninterpretedOption.NamePart → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.UninterpretedOption.NamePart.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.UninterpretedOption.NamePart.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.UninterpretedOption.NamePart) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.UninterpretedOption.NamePart := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 2 previous.isSome) : (google.protobuf.UninterpretedOption.NamePart × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.UninterpretedOption.NamePart × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 1
        match value? with
        | _root_.Option.some value => return ({ st with name_part := value }, seen.set! 0 _root_.Bool.true)
        | _root_.Option.none => return (st, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 2
        match value? with
        | _root_.Option.some value => return ({ st with is_extension := value }, seen.set! 1 _root_.Bool.true)
        | _root_.Option.none => return (st, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  if !seen[0]! then
    _root_.MonadExcept.throw (Protobuf.Encoding.ProtoError.missingRequiredField "required field `google.protobuf.UninterpretedOption.NamePart.name_part` is missing when decoding the message")
  if !seen[1]! then
    _root_.MonadExcept.throw (Protobuf.Encoding.ProtoError.missingRequiredField "required field `google.protobuf.UninterpretedOption.NamePart.is_extension` is missing when decoding the message")
  return st

partial def google.protobuf.UninterpretedOption.NamePart.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.UninterpretedOption.NamePart := fun options depth =>
  google.protobuf.UninterpretedOption.NamePart.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.UninterpretedOption.NamePart.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.UninterpretedOption.NamePart :=
  google.protobuf.UninterpretedOption.NamePart.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.UninterpretedOption.NamePart.merge : google.protobuf.UninterpretedOption.NamePart → google.protobuf.UninterpretedOption.NamePart → google.protobuf.UninterpretedOption.NamePart := fun a b =>
  {
    name_part := b.name_part
    is_extension := b.is_extension
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.UninterpretedOption.NamePart.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.UninterpretedOption.NamePart) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.UninterpretedOption.NamePart.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.UninterpretedOption.NamePart.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.UninterpretedOption.NamePart) :=
  google.protobuf.UninterpretedOption.NamePart.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.UninterpretedOption.NamePart.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.UninterpretedOption.NamePart) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.UninterpretedOption.NamePart.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.UninterpretedOption.NamePart.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.UninterpretedOption.NamePart) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.UninterpretedOption.NamePart.fromMessage

partial def google.protobuf.UninterpretedOption.NamePart.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.UninterpretedOption.NamePart → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.UninterpretedOption.NamePart.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.UninterpretedOption.NamePart.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.UninterpretedOption.NamePart → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.UninterpretedOption.NamePart.toMessageWithOptions options x))

partial def google.protobuf.UninterpretedOption.NamePart.encode : google.protobuf.UninterpretedOption.NamePart → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.UninterpretedOption.NamePart.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.UninterpretedOption.NamePart.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.UninterpretedOption.NamePart := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.UninterpretedOption.NamePart.fromMessageWithOptions options 0 msg

partial def google.protobuf.UninterpretedOption.NamePart.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.UninterpretedOption.NamePart :=
  google.protobuf.UninterpretedOption.NamePart.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

end

def google.protobuf.UninterpretedOption.NamePart.has_name_part (m : google.protobuf.UninterpretedOption.NamePart) : _root_.Bool :=
  m.name_part != _root_.Inhabited.default

def google.protobuf.UninterpretedOption.NamePart.has_is_extension (m : google.protobuf.UninterpretedOption.NamePart) : _root_.Bool :=
  m.is_extension != _root_.Inhabited.default

structure google.protobuf.UninterpretedOption where
  name : _root_.Array google.protobuf.UninterpretedOption.NamePart := #[]
  identifier_value : _root_.Option _root_.String := _root_.Option.none
  positive_int_value : _root_.Option _root_.UInt64 := _root_.Option.none
  negative_int_value : _root_.Option _root_.Int64 := _root_.Option.none
  double_value : _root_.Option _root_.Float := _root_.Option.none
  string_value : _root_.Option _root_.ByteArray := _root_.Option.none
  aggregate_value : _root_.Option _root_.String := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.UninterpretedOption.«Default.Value» : google.protobuf.UninterpretedOption :=
  {
    name := #[]
    identifier_value := _root_.Option.none
    positive_int_value := _root_.Option.none
    negative_int_value := _root_.Option.none
    double_value := _root_.Option.none
    string_value := _root_.Option.none
    aggregate_value := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.UninterpretedOption.instInhabited? : _root_.Inhabited google.protobuf.UninterpretedOption :=
  ⟨google.protobuf.UninterpretedOption.«Default.Value»⟩

end

mutual

partial def google.protobuf.UninterpretedOption.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.UninterpretedOption → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 7
  let msg ← if val.name.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 2 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.UninterpretedOption.NamePart.toMessageWithOptions options)) val.name) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.identifier_value) msg
  let msg ← Protobuf.Encoding.Generated.setOption 4 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_uint64 val.positive_int_value) msg
  let msg ← Protobuf.Encoding.Generated.setOption 5 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int64 val.negative_int_value) msg
  let msg ← Protobuf.Encoding.Generated.setOption 6 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofI64_double val.double_value) msg
  let msg ← Protobuf.Encoding.Generated.setOption 7 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBytes val.string_value) msg
  let msg ← Protobuf.Encoding.Generated.setOption 8 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.aggregate_value) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.UninterpretedOption.toMessage : google.protobuf.UninterpretedOption → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.UninterpretedOption.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.UninterpretedOption.builder : google.protobuf.UninterpretedOption → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.UninterpretedOption.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.UninterpretedOption.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.UninterpretedOption) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.UninterpretedOption := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.UninterpretedOption × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.UninterpretedOption × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.UninterpretedOption.NamePart.decoderRepWithOptions options depth recordMsg 2
        return ({ st with name := st.name ++ values }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 3
        return ({ st with identifier_value := value? }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_uint64? recordMsg 4
        return ({ st with positive_int_value := value? }, seen)) unknown
    else if r.fieldNum == 5 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int64? recordMsg 5
        return ({ st with negative_int_value := value? }, seen)) unknown
    else if r.fieldNum == 6 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getI64_double? recordMsg 6
        return ({ st with double_value := value? }, seen)) unknown
    else if r.fieldNum == 7 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBytes? recordMsg 7
        return ({ st with string_value := value? }, seen)) unknown
    else if r.fieldNum == 8 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 8
        return ({ st with aggregate_value := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.UninterpretedOption.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.UninterpretedOption := fun options depth =>
  google.protobuf.UninterpretedOption.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.UninterpretedOption.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.UninterpretedOption :=
  google.protobuf.UninterpretedOption.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.UninterpretedOption.merge : google.protobuf.UninterpretedOption → google.protobuf.UninterpretedOption → google.protobuf.UninterpretedOption := fun a b =>
  {
    name := a.name ++ b.name
    identifier_value := b.identifier_value <|> a.identifier_value
    positive_int_value := b.positive_int_value <|> a.positive_int_value
    negative_int_value := b.negative_int_value <|> a.negative_int_value
    double_value := b.double_value <|> a.double_value
    string_value := b.string_value <|> a.string_value
    aggregate_value := b.aggregate_value <|> a.aggregate_value
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.UninterpretedOption.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.UninterpretedOption) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.UninterpretedOption.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.UninterpretedOption.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.UninterpretedOption) :=
  google.protobuf.UninterpretedOption.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.UninterpretedOption.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.UninterpretedOption) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.UninterpretedOption.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.UninterpretedOption.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.UninterpretedOption) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.UninterpretedOption.fromMessage

partial def google.protobuf.UninterpretedOption.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.UninterpretedOption → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.UninterpretedOption.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.UninterpretedOption.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.UninterpretedOption → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.UninterpretedOption.toMessageWithOptions options x))

partial def google.protobuf.UninterpretedOption.encode : google.protobuf.UninterpretedOption → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.UninterpretedOption.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.UninterpretedOption.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.UninterpretedOption := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.UninterpretedOption.fromMessageWithOptions options 0 msg

partial def google.protobuf.UninterpretedOption.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.UninterpretedOption :=
  google.protobuf.UninterpretedOption.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.UninterpretedOption.identifier_valueD (m : google.protobuf.UninterpretedOption) : _root_.String :=
  m.identifier_value.getD _root_.Inhabited.default

partial def google.protobuf.UninterpretedOption.positive_int_valueD (m : google.protobuf.UninterpretedOption) : _root_.UInt64 :=
  m.positive_int_value.getD _root_.Inhabited.default

partial def google.protobuf.UninterpretedOption.negative_int_valueD (m : google.protobuf.UninterpretedOption) : _root_.Int64 :=
  m.negative_int_value.getD _root_.Inhabited.default

partial def google.protobuf.UninterpretedOption.double_valueD (m : google.protobuf.UninterpretedOption) : _root_.Float :=
  m.double_value.getD _root_.Inhabited.default

partial def google.protobuf.UninterpretedOption.string_valueD (m : google.protobuf.UninterpretedOption) : _root_.ByteArray :=
  m.string_value.getD _root_.Inhabited.default

partial def google.protobuf.UninterpretedOption.aggregate_valueD (m : google.protobuf.UninterpretedOption) : _root_.String :=
  m.aggregate_value.getD _root_.Inhabited.default

end

def google.protobuf.UninterpretedOption.has_name (m : google.protobuf.UninterpretedOption) : _root_.Bool :=
  !m.name.isEmpty

def google.protobuf.UninterpretedOption.has_identifier_value (m : google.protobuf.UninterpretedOption) : _root_.Bool :=
  m.identifier_value.isSome

def google.protobuf.UninterpretedOption.has_positive_int_value (m : google.protobuf.UninterpretedOption) : _root_.Bool :=
  m.positive_int_value.isSome

def google.protobuf.UninterpretedOption.has_negative_int_value (m : google.protobuf.UninterpretedOption) : _root_.Bool :=
  m.negative_int_value.isSome

def google.protobuf.UninterpretedOption.has_double_value (m : google.protobuf.UninterpretedOption) : _root_.Bool :=
  m.double_value.isSome

def google.protobuf.UninterpretedOption.has_string_value (m : google.protobuf.UninterpretedOption) : _root_.Bool :=
  m.string_value.isSome

def google.protobuf.UninterpretedOption.has_aggregate_value (m : google.protobuf.UninterpretedOption) : _root_.Bool :=
  m.aggregate_value.isSome

structure google.protobuf.FieldOptions where
  ctype : _root_.Option google.protobuf.FieldOptions.CType := _root_.Option.none
  packed : _root_.Option _root_.Bool := _root_.Option.none
  jstype : _root_.Option google.protobuf.FieldOptions.JSType := _root_.Option.none
  lazy : _root_.Option _root_.Bool := _root_.Option.none
  unverified_lazy : _root_.Option _root_.Bool := _root_.Option.none
  deprecated : _root_.Option _root_.Bool := _root_.Option.none
  weak : _root_.Option _root_.Bool := _root_.Option.none
  debug_redact : _root_.Option _root_.Bool := _root_.Option.none
  retention : _root_.Option google.protobuf.FieldOptions.OptionRetention := _root_.Option.none
  targets : _root_.Array google.protobuf.FieldOptions.OptionTargetType := #[]
  edition_defaults : _root_.Array google.protobuf.FieldOptions.EditionDefault := #[]
  features : _root_.Option google.protobuf.FeatureSet := _root_.Option.none
  feature_support : _root_.Option google.protobuf.FieldOptions.FeatureSupport := _root_.Option.none
  uninterpreted_option : _root_.Array google.protobuf.UninterpretedOption := #[]
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.FieldOptions.«Default.Value» : google.protobuf.FieldOptions :=
  {
    ctype := _root_.Option.none
    packed := _root_.Option.none
    jstype := _root_.Option.none
    lazy := _root_.Option.none
    unverified_lazy := _root_.Option.none
    deprecated := _root_.Option.none
    weak := _root_.Option.none
    debug_redact := _root_.Option.none
    retention := _root_.Option.none
    targets := #[]
    edition_defaults := #[]
    features := _root_.Option.none
    feature_support := _root_.Option.none
    uninterpreted_option := #[]
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.FieldOptions.instInhabited? : _root_.Inhabited google.protobuf.FieldOptions :=
  ⟨google.protobuf.FieldOptions.«Default.Value»⟩

end

mutual

partial def google.protobuf.FieldOptions.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FieldOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 14
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM google.protobuf.FieldOptions.CType.builder val.ctype) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.packed) msg
  let msg ← Protobuf.Encoding.Generated.setOption 6 (_root_.Option.mapM google.protobuf.FieldOptions.JSType.builder val.jstype) msg
  let msg ← Protobuf.Encoding.Generated.setOption 5 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.lazy) msg
  let msg ← Protobuf.Encoding.Generated.setOption 15 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.unverified_lazy) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.deprecated) msg
  let msg ← Protobuf.Encoding.Generated.setOption 10 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.weak) msg
  let msg ← Protobuf.Encoding.Generated.setOption 16 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.debug_redact) msg
  let msg ← Protobuf.Encoding.Generated.setOption 17 (_root_.Option.mapM google.protobuf.FieldOptions.OptionRetention.builder val.retention) msg
  let msg ← if val.targets.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 19 (_root_.Array.mapM google.protobuf.FieldOptions.OptionTargetType.builder val.targets) msg
  let msg ← if val.edition_defaults.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 20 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FieldOptions.EditionDefault.toMessageWithOptions options)) val.edition_defaults) msg
  let msg ← Protobuf.Encoding.Generated.setOption 21 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FeatureSet.toMessageWithOptions options)) val.features) msg
  let msg ← Protobuf.Encoding.Generated.setOption 22 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FieldOptions.FeatureSupport.toMessageWithOptions options)) val.feature_support) msg
  let msg ← if val.uninterpreted_option.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 999 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.UninterpretedOption.toMessageWithOptions options)) val.uninterpreted_option) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.FieldOptions.toMessage : google.protobuf.FieldOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.FieldOptions.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FieldOptions.builder : google.protobuf.FieldOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.FieldOptions.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.FieldOptions.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.FieldOptions) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.FieldOptions × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.FieldOptions × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FieldOptions.CType.decoder? recordMsg 1
        return ({ st with ctype := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 2
        return ({ st with packed := value? }, seen)) unknown
    else if r.fieldNum == 6 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FieldOptions.JSType.decoder? recordMsg 6
        return ({ st with jstype := value? }, seen)) unknown
    else if r.fieldNum == 5 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 5
        return ({ st with lazy := value? }, seen)) unknown
    else if r.fieldNum == 15 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 15
        return ({ st with unverified_lazy := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 3
        return ({ st with deprecated := value? }, seen)) unknown
    else if r.fieldNum == 10 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 10
        return ({ st with weak := value? }, seen)) unknown
    else if r.fieldNum == 16 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 16
        return ({ st with debug_redact := value? }, seen)) unknown
    else if r.fieldNum == 17 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FieldOptions.OptionRetention.decoder? recordMsg 17
        return ({ st with retention := value? }, seen)) unknown
    else if r.fieldNum == 19 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.FieldOptions.OptionTargetType.decoder_rep recordMsg 19
        return ({ st with targets := st.targets ++ values }, seen)) unknown
    else if r.fieldNum == 20 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.FieldOptions.EditionDefault.decoderRepWithOptions options depth recordMsg 20
        return ({ st with edition_defaults := st.edition_defaults ++ values }, seen)) unknown
    else if r.fieldNum == 21 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSet.«_pb$decodeInto» options depth recordMsg 21 st.features
        return ({ st with features := value }, seen)) unknown
    else if r.fieldNum == 22 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FieldOptions.FeatureSupport.«_pb$decodeInto» options depth recordMsg 22 st.feature_support
        return ({ st with feature_support := value }, seen)) unknown
    else if r.fieldNum == 999 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.UninterpretedOption.decoderRepWithOptions options depth recordMsg 999
        return ({ st with uninterpreted_option := st.uninterpreted_option ++ values }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.FieldOptions.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions := fun options depth =>
  google.protobuf.FieldOptions.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.FieldOptions.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions :=
  google.protobuf.FieldOptions.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FieldOptions.merge : google.protobuf.FieldOptions → google.protobuf.FieldOptions → google.protobuf.FieldOptions := fun a b =>
  {
    ctype := b.ctype <|> a.ctype
    packed := b.packed <|> a.packed
    jstype := b.jstype <|> a.jstype
    lazy := b.lazy <|> a.lazy
    unverified_lazy := b.unverified_lazy <|> a.unverified_lazy
    deprecated := b.deprecated <|> a.deprecated
    weak := b.weak <|> a.weak
    debug_redact := b.debug_redact <|> a.debug_redact
    retention := b.retention <|> a.retention
    targets := a.targets ++ b.targets
    edition_defaults := a.edition_defaults ++ b.edition_defaults
    features := Protobuf.Encoding.Generated.mergeOption google.protobuf.FeatureSet.merge a.features b.features
    feature_support := Protobuf.Encoding.Generated.mergeOption google.protobuf.FieldOptions.FeatureSupport.merge a.feature_support b.feature_support
    uninterpreted_option := a.uninterpreted_option ++ b.uninterpreted_option
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.FieldOptions.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldOptions) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FieldOptions.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.FieldOptions.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldOptions) :=
  google.protobuf.FieldOptions.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FieldOptions.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.FieldOptions.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.FieldOptions.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldOptions) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.FieldOptions.fromMessage

partial def google.protobuf.FieldOptions.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.FieldOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.FieldOptions.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.FieldOptions.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FieldOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.FieldOptions.toMessageWithOptions options x))

partial def google.protobuf.FieldOptions.encode : google.protobuf.FieldOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.FieldOptions.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FieldOptions.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.FieldOptions.fromMessageWithOptions options 0 msg

partial def google.protobuf.FieldOptions.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldOptions :=
  google.protobuf.FieldOptions.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.FieldOptions.ctypeD (m : google.protobuf.FieldOptions) : google.protobuf.FieldOptions.CType :=
  m.ctype.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.packedD (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.packed.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.jstypeD (m : google.protobuf.FieldOptions) : google.protobuf.FieldOptions.JSType :=
  m.jstype.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.lazyD (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.lazy.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.unverified_lazyD (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.unverified_lazy.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.deprecatedD (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.deprecated.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.weakD (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.weak.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.debug_redactD (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.debug_redact.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.retentionD (m : google.protobuf.FieldOptions) : google.protobuf.FieldOptions.OptionRetention :=
  m.retention.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.featuresD (m : google.protobuf.FieldOptions) : google.protobuf.FeatureSet :=
  m.features.getD _root_.Inhabited.default

partial def google.protobuf.FieldOptions.feature_supportD (m : google.protobuf.FieldOptions) : google.protobuf.FieldOptions.FeatureSupport :=
  m.feature_support.getD _root_.Inhabited.default

end

def google.protobuf.FieldOptions.has_ctype (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.ctype.isSome

def google.protobuf.FieldOptions.has_packed (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.packed.isSome

def google.protobuf.FieldOptions.has_jstype (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.jstype.isSome

def google.protobuf.FieldOptions.has_lazy (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.lazy.isSome

def google.protobuf.FieldOptions.has_unverified_lazy (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.unverified_lazy.isSome

def google.protobuf.FieldOptions.has_deprecated (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.deprecated.isSome

def google.protobuf.FieldOptions.has_weak (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.weak.isSome

def google.protobuf.FieldOptions.has_debug_redact (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.debug_redact.isSome

def google.protobuf.FieldOptions.has_retention (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.retention.isSome

def google.protobuf.FieldOptions.has_targets (m : google.protobuf.FieldOptions) : _root_.Bool :=
  !m.targets.isEmpty

def google.protobuf.FieldOptions.has_edition_defaults (m : google.protobuf.FieldOptions) : _root_.Bool :=
  !m.edition_defaults.isEmpty

def google.protobuf.FieldOptions.has_features (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.features.isSome

def google.protobuf.FieldOptions.has_feature_support (m : google.protobuf.FieldOptions) : _root_.Bool :=
  m.feature_support.isSome

def google.protobuf.FieldOptions.has_uninterpreted_option (m : google.protobuf.FieldOptions) : _root_.Bool :=
  !m.uninterpreted_option.isEmpty

attribute [deprecated "protobuf: deprecated field" (since := "schema")] google.protobuf.FieldOptions.weak

structure google.protobuf.FieldDescriptorProto where
  name : _root_.Option _root_.String := _root_.Option.none
  number : _root_.Option _root_.Int32 := _root_.Option.none
  label : _root_.Option google.protobuf.FieldDescriptorProto.Label := _root_.Option.none
  type : _root_.Option google.protobuf.FieldDescriptorProto.«Type» := _root_.Option.none
  type_name : _root_.Option _root_.String := _root_.Option.none
  extendee : _root_.Option _root_.String := _root_.Option.none
  default_value : _root_.Option _root_.String := _root_.Option.none
  oneof_index : _root_.Option _root_.Int32 := _root_.Option.none
  json_name : _root_.Option _root_.String := _root_.Option.none
  options : _root_.Option google.protobuf.FieldOptions := _root_.Option.none
  proto3_optional : _root_.Option _root_.Bool := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.FieldDescriptorProto.«Default.Value» : google.protobuf.FieldDescriptorProto :=
  {
    name := _root_.Option.none
    number := _root_.Option.none
    label := _root_.Option.none
    type := _root_.Option.none
    type_name := _root_.Option.none
    extendee := _root_.Option.none
    default_value := _root_.Option.none
    oneof_index := _root_.Option.none
    json_name := _root_.Option.none
    options := _root_.Option.none
    proto3_optional := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.FieldDescriptorProto.instInhabited? : _root_.Inhabited google.protobuf.FieldDescriptorProto :=
  ⟨google.protobuf.FieldDescriptorProto.«Default.Value»⟩

end

mutual

partial def google.protobuf.FieldDescriptorProto.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FieldDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 11
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.name) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.number) msg
  let msg ← Protobuf.Encoding.Generated.setOption 4 (_root_.Option.mapM google.protobuf.FieldDescriptorProto.Label.builder val.label) msg
  let msg ← Protobuf.Encoding.Generated.setOption 5 (_root_.Option.mapM google.protobuf.FieldDescriptorProto.«Type».builder val.type) msg
  let msg ← Protobuf.Encoding.Generated.setOption 6 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.type_name) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.extendee) msg
  let msg ← Protobuf.Encoding.Generated.setOption 7 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.default_value) msg
  let msg ← Protobuf.Encoding.Generated.setOption 9 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.oneof_index) msg
  let msg ← Protobuf.Encoding.Generated.setOption 10 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.json_name) msg
  let msg ← Protobuf.Encoding.Generated.setOption 8 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FieldOptions.toMessageWithOptions options)) val.options) msg
  let msg ← Protobuf.Encoding.Generated.setOption 17 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.proto3_optional) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.FieldDescriptorProto.toMessage : google.protobuf.FieldDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.FieldDescriptorProto.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FieldDescriptorProto.builder : google.protobuf.FieldDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.FieldDescriptorProto.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.FieldDescriptorProto.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.FieldDescriptorProto) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldDescriptorProto := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.FieldDescriptorProto × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.FieldDescriptorProto × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 1
        return ({ st with name := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 3
        return ({ st with number := value? }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FieldDescriptorProto.Label.decoder? recordMsg 4
        return ({ st with label := value? }, seen)) unknown
    else if r.fieldNum == 5 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FieldDescriptorProto.«Type».decoder? recordMsg 5
        return ({ st with type := value? }, seen)) unknown
    else if r.fieldNum == 6 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 6
        return ({ st with type_name := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 2
        return ({ st with extendee := value? }, seen)) unknown
    else if r.fieldNum == 7 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 7
        return ({ st with default_value := value? }, seen)) unknown
    else if r.fieldNum == 9 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 9
        return ({ st with oneof_index := value? }, seen)) unknown
    else if r.fieldNum == 10 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 10
        return ({ st with json_name := value? }, seen)) unknown
    else if r.fieldNum == 8 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FieldOptions.«_pb$decodeInto» options depth recordMsg 8 st.options
        return ({ st with options := value }, seen)) unknown
    else if r.fieldNum == 17 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 17
        return ({ st with proto3_optional := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.FieldDescriptorProto.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldDescriptorProto := fun options depth =>
  google.protobuf.FieldDescriptorProto.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.FieldDescriptorProto.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldDescriptorProto :=
  google.protobuf.FieldDescriptorProto.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FieldDescriptorProto.merge : google.protobuf.FieldDescriptorProto → google.protobuf.FieldDescriptorProto → google.protobuf.FieldDescriptorProto := fun a b =>
  {
    name := b.name <|> a.name
    number := b.number <|> a.number
    label := b.label <|> a.label
    type := b.type <|> a.type
    type_name := b.type_name <|> a.type_name
    extendee := b.extendee <|> a.extendee
    default_value := b.default_value <|> a.default_value
    oneof_index := b.oneof_index <|> a.oneof_index
    json_name := b.json_name <|> a.json_name
    options := Protobuf.Encoding.Generated.mergeOption google.protobuf.FieldOptions.merge a.options b.options
    proto3_optional := b.proto3_optional <|> a.proto3_optional
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.FieldDescriptorProto.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldDescriptorProto) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FieldDescriptorProto.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.FieldDescriptorProto.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FieldDescriptorProto) :=
  google.protobuf.FieldDescriptorProto.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FieldDescriptorProto.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldDescriptorProto) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.FieldDescriptorProto.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.FieldDescriptorProto.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FieldDescriptorProto) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.FieldDescriptorProto.fromMessage

partial def google.protobuf.FieldDescriptorProto.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.FieldDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.FieldDescriptorProto.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.FieldDescriptorProto.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FieldDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.FieldDescriptorProto.toMessageWithOptions options x))

partial def google.protobuf.FieldDescriptorProto.encode : google.protobuf.FieldDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.FieldDescriptorProto.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FieldDescriptorProto.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldDescriptorProto := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.FieldDescriptorProto.fromMessageWithOptions options 0 msg

partial def google.protobuf.FieldDescriptorProto.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FieldDescriptorProto :=
  google.protobuf.FieldDescriptorProto.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.FieldDescriptorProto.nameD (m : google.protobuf.FieldDescriptorProto) : _root_.String :=
  m.name.getD _root_.Inhabited.default

partial def google.protobuf.FieldDescriptorProto.numberD (m : google.protobuf.FieldDescriptorProto) : _root_.Int32 :=
  m.number.getD _root_.Inhabited.default

partial def google.protobuf.FieldDescriptorProto.labelD (m : google.protobuf.FieldDescriptorProto) : google.protobuf.FieldDescriptorProto.Label :=
  m.label.getD _root_.Inhabited.default

partial def google.protobuf.FieldDescriptorProto.typeD (m : google.protobuf.FieldDescriptorProto) : google.protobuf.FieldDescriptorProto.«Type» :=
  m.type.getD _root_.Inhabited.default

partial def google.protobuf.FieldDescriptorProto.type_nameD (m : google.protobuf.FieldDescriptorProto) : _root_.String :=
  m.type_name.getD _root_.Inhabited.default

partial def google.protobuf.FieldDescriptorProto.extendeeD (m : google.protobuf.FieldDescriptorProto) : _root_.String :=
  m.extendee.getD _root_.Inhabited.default

partial def google.protobuf.FieldDescriptorProto.default_valueD (m : google.protobuf.FieldDescriptorProto) : _root_.String :=
  m.default_value.getD _root_.Inhabited.default

partial def google.protobuf.FieldDescriptorProto.oneof_indexD (m : google.protobuf.FieldDescriptorProto) : _root_.Int32 :=
  m.oneof_index.getD _root_.Inhabited.default

partial def google.protobuf.FieldDescriptorProto.json_nameD (m : google.protobuf.FieldDescriptorProto) : _root_.String :=
  m.json_name.getD _root_.Inhabited.default

partial def google.protobuf.FieldDescriptorProto.optionsD (m : google.protobuf.FieldDescriptorProto) : google.protobuf.FieldOptions :=
  m.options.getD _root_.Inhabited.default

partial def google.protobuf.FieldDescriptorProto.proto3_optionalD (m : google.protobuf.FieldDescriptorProto) : _root_.Bool :=
  m.proto3_optional.getD _root_.Inhabited.default

end

def google.protobuf.FieldDescriptorProto.has_name (m : google.protobuf.FieldDescriptorProto) : _root_.Bool :=
  m.name.isSome

def google.protobuf.FieldDescriptorProto.has_number (m : google.protobuf.FieldDescriptorProto) : _root_.Bool :=
  m.number.isSome

def google.protobuf.FieldDescriptorProto.has_label (m : google.protobuf.FieldDescriptorProto) : _root_.Bool :=
  m.label.isSome

def google.protobuf.FieldDescriptorProto.has_type (m : google.protobuf.FieldDescriptorProto) : _root_.Bool :=
  m.type.isSome

def google.protobuf.FieldDescriptorProto.has_type_name (m : google.protobuf.FieldDescriptorProto) : _root_.Bool :=
  m.type_name.isSome

def google.protobuf.FieldDescriptorProto.has_extendee (m : google.protobuf.FieldDescriptorProto) : _root_.Bool :=
  m.extendee.isSome

def google.protobuf.FieldDescriptorProto.has_default_value (m : google.protobuf.FieldDescriptorProto) : _root_.Bool :=
  m.default_value.isSome

def google.protobuf.FieldDescriptorProto.has_oneof_index (m : google.protobuf.FieldDescriptorProto) : _root_.Bool :=
  m.oneof_index.isSome

def google.protobuf.FieldDescriptorProto.has_json_name (m : google.protobuf.FieldDescriptorProto) : _root_.Bool :=
  m.json_name.isSome

def google.protobuf.FieldDescriptorProto.has_options (m : google.protobuf.FieldDescriptorProto) : _root_.Bool :=
  m.options.isSome

def google.protobuf.FieldDescriptorProto.has_proto3_optional (m : google.protobuf.FieldDescriptorProto) : _root_.Bool :=
  m.proto3_optional.isSome

structure google.protobuf.EnumValueOptions where
  deprecated : _root_.Option _root_.Bool := _root_.Option.none
  features : _root_.Option google.protobuf.FeatureSet := _root_.Option.none
  debug_redact : _root_.Option _root_.Bool := _root_.Option.none
  feature_support : _root_.Option google.protobuf.FieldOptions.FeatureSupport := _root_.Option.none
  uninterpreted_option : _root_.Array google.protobuf.UninterpretedOption := #[]
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.EnumValueOptions.«Default.Value» : google.protobuf.EnumValueOptions :=
  {
    deprecated := _root_.Option.none
    features := _root_.Option.none
    debug_redact := _root_.Option.none
    feature_support := _root_.Option.none
    uninterpreted_option := #[]
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.EnumValueOptions.instInhabited? : _root_.Inhabited google.protobuf.EnumValueOptions :=
  ⟨google.protobuf.EnumValueOptions.«Default.Value»⟩

end

mutual

partial def google.protobuf.EnumValueOptions.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumValueOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 5
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.deprecated) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FeatureSet.toMessageWithOptions options)) val.features) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.debug_redact) msg
  let msg ← Protobuf.Encoding.Generated.setOption 4 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FieldOptions.FeatureSupport.toMessageWithOptions options)) val.feature_support) msg
  let msg ← if val.uninterpreted_option.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 999 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.UninterpretedOption.toMessageWithOptions options)) val.uninterpreted_option) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.EnumValueOptions.toMessage : google.protobuf.EnumValueOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.EnumValueOptions.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.EnumValueOptions.builder : google.protobuf.EnumValueOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.EnumValueOptions.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.EnumValueOptions.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.EnumValueOptions) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumValueOptions := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.EnumValueOptions × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.EnumValueOptions × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 1
        return ({ st with deprecated := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSet.«_pb$decodeInto» options depth recordMsg 2 st.features
        return ({ st with features := value }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 3
        return ({ st with debug_redact := value? }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FieldOptions.FeatureSupport.«_pb$decodeInto» options depth recordMsg 4 st.feature_support
        return ({ st with feature_support := value }, seen)) unknown
    else if r.fieldNum == 999 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.UninterpretedOption.decoderRepWithOptions options depth recordMsg 999
        return ({ st with uninterpreted_option := st.uninterpreted_option ++ values }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.EnumValueOptions.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumValueOptions := fun options depth =>
  google.protobuf.EnumValueOptions.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.EnumValueOptions.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumValueOptions :=
  google.protobuf.EnumValueOptions.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.EnumValueOptions.merge : google.protobuf.EnumValueOptions → google.protobuf.EnumValueOptions → google.protobuf.EnumValueOptions := fun a b =>
  {
    deprecated := b.deprecated <|> a.deprecated
    features := Protobuf.Encoding.Generated.mergeOption google.protobuf.FeatureSet.merge a.features b.features
    debug_redact := b.debug_redact <|> a.debug_redact
    feature_support := Protobuf.Encoding.Generated.mergeOption google.protobuf.FieldOptions.FeatureSupport.merge a.feature_support b.feature_support
    uninterpreted_option := a.uninterpreted_option ++ b.uninterpreted_option
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.EnumValueOptions.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.EnumValueOptions) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.EnumValueOptions.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.EnumValueOptions.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.EnumValueOptions) :=
  google.protobuf.EnumValueOptions.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.EnumValueOptions.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.EnumValueOptions) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.EnumValueOptions.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.EnumValueOptions.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.EnumValueOptions) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.EnumValueOptions.fromMessage

partial def google.protobuf.EnumValueOptions.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumValueOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.EnumValueOptions.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.EnumValueOptions.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumValueOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.EnumValueOptions.toMessageWithOptions options x))

partial def google.protobuf.EnumValueOptions.encode : google.protobuf.EnumValueOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.EnumValueOptions.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.EnumValueOptions.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumValueOptions := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.EnumValueOptions.fromMessageWithOptions options 0 msg

partial def google.protobuf.EnumValueOptions.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumValueOptions :=
  google.protobuf.EnumValueOptions.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.EnumValueOptions.deprecatedD (m : google.protobuf.EnumValueOptions) : _root_.Bool :=
  m.deprecated.getD _root_.Inhabited.default

partial def google.protobuf.EnumValueOptions.featuresD (m : google.protobuf.EnumValueOptions) : google.protobuf.FeatureSet :=
  m.features.getD _root_.Inhabited.default

partial def google.protobuf.EnumValueOptions.debug_redactD (m : google.protobuf.EnumValueOptions) : _root_.Bool :=
  m.debug_redact.getD _root_.Inhabited.default

partial def google.protobuf.EnumValueOptions.feature_supportD (m : google.protobuf.EnumValueOptions) : google.protobuf.FieldOptions.FeatureSupport :=
  m.feature_support.getD _root_.Inhabited.default

end

def google.protobuf.EnumValueOptions.has_deprecated (m : google.protobuf.EnumValueOptions) : _root_.Bool :=
  m.deprecated.isSome

def google.protobuf.EnumValueOptions.has_features (m : google.protobuf.EnumValueOptions) : _root_.Bool :=
  m.features.isSome

def google.protobuf.EnumValueOptions.has_debug_redact (m : google.protobuf.EnumValueOptions) : _root_.Bool :=
  m.debug_redact.isSome

def google.protobuf.EnumValueOptions.has_feature_support (m : google.protobuf.EnumValueOptions) : _root_.Bool :=
  m.feature_support.isSome

def google.protobuf.EnumValueOptions.has_uninterpreted_option (m : google.protobuf.EnumValueOptions) : _root_.Bool :=
  !m.uninterpreted_option.isEmpty

structure google.protobuf.EnumValueDescriptorProto where
  name : _root_.Option _root_.String := _root_.Option.none
  number : _root_.Option _root_.Int32 := _root_.Option.none
  options : _root_.Option google.protobuf.EnumValueOptions := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.EnumValueDescriptorProto.«Default.Value» : google.protobuf.EnumValueDescriptorProto :=
  {
    name := _root_.Option.none
    number := _root_.Option.none
    options := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.EnumValueDescriptorProto.instInhabited? : _root_.Inhabited google.protobuf.EnumValueDescriptorProto :=
  ⟨google.protobuf.EnumValueDescriptorProto.«Default.Value»⟩

end

mutual

partial def google.protobuf.EnumValueDescriptorProto.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumValueDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 3
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.name) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.number) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.EnumValueOptions.toMessageWithOptions options)) val.options) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.EnumValueDescriptorProto.toMessage : google.protobuf.EnumValueDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.EnumValueDescriptorProto.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.EnumValueDescriptorProto.builder : google.protobuf.EnumValueDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.EnumValueDescriptorProto.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.EnumValueDescriptorProto.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.EnumValueDescriptorProto) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumValueDescriptorProto := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.EnumValueDescriptorProto × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.EnumValueDescriptorProto × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 1
        return ({ st with name := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 2
        return ({ st with number := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.EnumValueOptions.«_pb$decodeInto» options depth recordMsg 3 st.options
        return ({ st with options := value }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.EnumValueDescriptorProto.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumValueDescriptorProto := fun options depth =>
  google.protobuf.EnumValueDescriptorProto.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.EnumValueDescriptorProto.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumValueDescriptorProto :=
  google.protobuf.EnumValueDescriptorProto.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.EnumValueDescriptorProto.merge : google.protobuf.EnumValueDescriptorProto → google.protobuf.EnumValueDescriptorProto → google.protobuf.EnumValueDescriptorProto := fun a b =>
  {
    name := b.name <|> a.name
    number := b.number <|> a.number
    options := Protobuf.Encoding.Generated.mergeOption google.protobuf.EnumValueOptions.merge a.options b.options
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.EnumValueDescriptorProto.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.EnumValueDescriptorProto) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.EnumValueDescriptorProto.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.EnumValueDescriptorProto.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.EnumValueDescriptorProto) :=
  google.protobuf.EnumValueDescriptorProto.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.EnumValueDescriptorProto.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.EnumValueDescriptorProto) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.EnumValueDescriptorProto.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.EnumValueDescriptorProto.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.EnumValueDescriptorProto) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.EnumValueDescriptorProto.fromMessage

partial def google.protobuf.EnumValueDescriptorProto.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumValueDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.EnumValueDescriptorProto.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.EnumValueDescriptorProto.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumValueDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.EnumValueDescriptorProto.toMessageWithOptions options x))

partial def google.protobuf.EnumValueDescriptorProto.encode : google.protobuf.EnumValueDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.EnumValueDescriptorProto.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.EnumValueDescriptorProto.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumValueDescriptorProto := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.EnumValueDescriptorProto.fromMessageWithOptions options 0 msg

partial def google.protobuf.EnumValueDescriptorProto.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumValueDescriptorProto :=
  google.protobuf.EnumValueDescriptorProto.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.EnumValueDescriptorProto.nameD (m : google.protobuf.EnumValueDescriptorProto) : _root_.String :=
  m.name.getD _root_.Inhabited.default

partial def google.protobuf.EnumValueDescriptorProto.numberD (m : google.protobuf.EnumValueDescriptorProto) : _root_.Int32 :=
  m.number.getD _root_.Inhabited.default

partial def google.protobuf.EnumValueDescriptorProto.optionsD (m : google.protobuf.EnumValueDescriptorProto) : google.protobuf.EnumValueOptions :=
  m.options.getD _root_.Inhabited.default

end

def google.protobuf.EnumValueDescriptorProto.has_name (m : google.protobuf.EnumValueDescriptorProto) : _root_.Bool :=
  m.name.isSome

def google.protobuf.EnumValueDescriptorProto.has_number (m : google.protobuf.EnumValueDescriptorProto) : _root_.Bool :=
  m.number.isSome

def google.protobuf.EnumValueDescriptorProto.has_options (m : google.protobuf.EnumValueDescriptorProto) : _root_.Bool :=
  m.options.isSome

structure google.protobuf.EnumOptions where
  allow_alias : _root_.Option _root_.Bool := _root_.Option.none
  deprecated : _root_.Option _root_.Bool := _root_.Option.none
  deprecated_legacy_json_field_conflicts : _root_.Option _root_.Bool := _root_.Option.none
  features : _root_.Option google.protobuf.FeatureSet := _root_.Option.none
  uninterpreted_option : _root_.Array google.protobuf.UninterpretedOption := #[]
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.EnumOptions.«Default.Value» : google.protobuf.EnumOptions :=
  {
    allow_alias := _root_.Option.none
    deprecated := _root_.Option.none
    deprecated_legacy_json_field_conflicts := _root_.Option.none
    features := _root_.Option.none
    uninterpreted_option := #[]
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.EnumOptions.instInhabited? : _root_.Inhabited google.protobuf.EnumOptions :=
  ⟨google.protobuf.EnumOptions.«Default.Value»⟩

end

mutual

partial def google.protobuf.EnumOptions.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 5
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.allow_alias) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.deprecated) msg
  let msg ← Protobuf.Encoding.Generated.setOption 6 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.deprecated_legacy_json_field_conflicts) msg
  let msg ← Protobuf.Encoding.Generated.setOption 7 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FeatureSet.toMessageWithOptions options)) val.features) msg
  let msg ← if val.uninterpreted_option.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 999 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.UninterpretedOption.toMessageWithOptions options)) val.uninterpreted_option) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.EnumOptions.toMessage : google.protobuf.EnumOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.EnumOptions.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.EnumOptions.builder : google.protobuf.EnumOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.EnumOptions.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.EnumOptions.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.EnumOptions) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumOptions := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.EnumOptions × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.EnumOptions × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 2
        return ({ st with allow_alias := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 3
        return ({ st with deprecated := value? }, seen)) unknown
    else if r.fieldNum == 6 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 6
        return ({ st with deprecated_legacy_json_field_conflicts := value? }, seen)) unknown
    else if r.fieldNum == 7 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSet.«_pb$decodeInto» options depth recordMsg 7 st.features
        return ({ st with features := value }, seen)) unknown
    else if r.fieldNum == 999 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.UninterpretedOption.decoderRepWithOptions options depth recordMsg 999
        return ({ st with uninterpreted_option := st.uninterpreted_option ++ values }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.EnumOptions.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumOptions := fun options depth =>
  google.protobuf.EnumOptions.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.EnumOptions.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumOptions :=
  google.protobuf.EnumOptions.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.EnumOptions.merge : google.protobuf.EnumOptions → google.protobuf.EnumOptions → google.protobuf.EnumOptions := fun a b =>
  {
    allow_alias := b.allow_alias <|> a.allow_alias
    deprecated := b.deprecated <|> a.deprecated
    deprecated_legacy_json_field_conflicts := b.deprecated_legacy_json_field_conflicts <|> a.deprecated_legacy_json_field_conflicts
    features := Protobuf.Encoding.Generated.mergeOption google.protobuf.FeatureSet.merge a.features b.features
    uninterpreted_option := a.uninterpreted_option ++ b.uninterpreted_option
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.EnumOptions.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.EnumOptions) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.EnumOptions.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.EnumOptions.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.EnumOptions) :=
  google.protobuf.EnumOptions.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.EnumOptions.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.EnumOptions) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.EnumOptions.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.EnumOptions.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.EnumOptions) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.EnumOptions.fromMessage

partial def google.protobuf.EnumOptions.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.EnumOptions.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.EnumOptions.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.EnumOptions.toMessageWithOptions options x))

partial def google.protobuf.EnumOptions.encode : google.protobuf.EnumOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.EnumOptions.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.EnumOptions.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumOptions := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.EnumOptions.fromMessageWithOptions options 0 msg

partial def google.protobuf.EnumOptions.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumOptions :=
  google.protobuf.EnumOptions.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.EnumOptions.allow_aliasD (m : google.protobuf.EnumOptions) : _root_.Bool :=
  m.allow_alias.getD _root_.Inhabited.default

partial def google.protobuf.EnumOptions.deprecatedD (m : google.protobuf.EnumOptions) : _root_.Bool :=
  m.deprecated.getD _root_.Inhabited.default

partial def google.protobuf.EnumOptions.deprecated_legacy_json_field_conflictsD (m : google.protobuf.EnumOptions) : _root_.Bool :=
  m.deprecated_legacy_json_field_conflicts.getD _root_.Inhabited.default

partial def google.protobuf.EnumOptions.featuresD (m : google.protobuf.EnumOptions) : google.protobuf.FeatureSet :=
  m.features.getD _root_.Inhabited.default

end

def google.protobuf.EnumOptions.has_allow_alias (m : google.protobuf.EnumOptions) : _root_.Bool :=
  m.allow_alias.isSome

def google.protobuf.EnumOptions.has_deprecated (m : google.protobuf.EnumOptions) : _root_.Bool :=
  m.deprecated.isSome

def google.protobuf.EnumOptions.has_deprecated_legacy_json_field_conflicts (m : google.protobuf.EnumOptions) : _root_.Bool :=
  m.deprecated_legacy_json_field_conflicts.isSome

def google.protobuf.EnumOptions.has_features (m : google.protobuf.EnumOptions) : _root_.Bool :=
  m.features.isSome

def google.protobuf.EnumOptions.has_uninterpreted_option (m : google.protobuf.EnumOptions) : _root_.Bool :=
  !m.uninterpreted_option.isEmpty

attribute [deprecated "protobuf: deprecated field" (since := "schema")] google.protobuf.EnumOptions.deprecated_legacy_json_field_conflicts

structure google.protobuf.EnumDescriptorProto.EnumReservedRange where
  start : _root_.Option _root_.Int32 := _root_.Option.none
  «end» : _root_.Option _root_.Int32 := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.«Default.Value» : google.protobuf.EnumDescriptorProto.EnumReservedRange :=
  {
    start := _root_.Option.none
    «end» := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.EnumDescriptorProto.EnumReservedRange.instInhabited? : _root_.Inhabited google.protobuf.EnumDescriptorProto.EnumReservedRange :=
  ⟨google.protobuf.EnumDescriptorProto.EnumReservedRange.«Default.Value»⟩

end

mutual

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumDescriptorProto.EnumReservedRange → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 2
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.start) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.«end») msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.toMessage : google.protobuf.EnumDescriptorProto.EnumReservedRange → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.EnumDescriptorProto.EnumReservedRange.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.builder : google.protobuf.EnumDescriptorProto.EnumReservedRange → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.EnumDescriptorProto.EnumReservedRange.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.EnumDescriptorProto.EnumReservedRange) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumDescriptorProto.EnumReservedRange := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.EnumDescriptorProto.EnumReservedRange × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.EnumDescriptorProto.EnumReservedRange × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 1
        return ({ st with start := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 2
        return ({ st with «end» := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumDescriptorProto.EnumReservedRange := fun options depth =>
  google.protobuf.EnumDescriptorProto.EnumReservedRange.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumDescriptorProto.EnumReservedRange :=
  google.protobuf.EnumDescriptorProto.EnumReservedRange.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.merge : google.protobuf.EnumDescriptorProto.EnumReservedRange → google.protobuf.EnumDescriptorProto.EnumReservedRange → google.protobuf.EnumDescriptorProto.EnumReservedRange := fun a b =>
  {
    start := b.start <|> a.start
    «end» := b.«end» <|> a.«end»
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.EnumDescriptorProto.EnumReservedRange) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.EnumDescriptorProto.EnumReservedRange.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.EnumDescriptorProto.EnumReservedRange) :=
  google.protobuf.EnumDescriptorProto.EnumReservedRange.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.EnumDescriptorProto.EnumReservedRange) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.EnumDescriptorProto.EnumReservedRange.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.EnumDescriptorProto.EnumReservedRange) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.EnumDescriptorProto.EnumReservedRange.fromMessage

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumDescriptorProto.EnumReservedRange → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.EnumDescriptorProto.EnumReservedRange.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumDescriptorProto.EnumReservedRange → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.EnumDescriptorProto.EnumReservedRange.toMessageWithOptions options x))

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.encode : google.protobuf.EnumDescriptorProto.EnumReservedRange → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.EnumDescriptorProto.EnumReservedRange.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumDescriptorProto.EnumReservedRange := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.EnumDescriptorProto.EnumReservedRange.fromMessageWithOptions options 0 msg

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumDescriptorProto.EnumReservedRange :=
  google.protobuf.EnumDescriptorProto.EnumReservedRange.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.startD (m : google.protobuf.EnumDescriptorProto.EnumReservedRange) : _root_.Int32 :=
  m.start.getD _root_.Inhabited.default

partial def google.protobuf.EnumDescriptorProto.EnumReservedRange.endD (m : google.protobuf.EnumDescriptorProto.EnumReservedRange) : _root_.Int32 :=
  m.«end».getD _root_.Inhabited.default

end

def google.protobuf.EnumDescriptorProto.EnumReservedRange.has_start (m : google.protobuf.EnumDescriptorProto.EnumReservedRange) : _root_.Bool :=
  m.start.isSome

def google.protobuf.EnumDescriptorProto.EnumReservedRange.has_end (m : google.protobuf.EnumDescriptorProto.EnumReservedRange) : _root_.Bool :=
  m.«end».isSome

structure google.protobuf.EnumDescriptorProto where
  name : _root_.Option _root_.String := _root_.Option.none
  value : _root_.Array google.protobuf.EnumValueDescriptorProto := #[]
  options : _root_.Option google.protobuf.EnumOptions := _root_.Option.none
  reserved_range : _root_.Array google.protobuf.EnumDescriptorProto.EnumReservedRange := #[]
  reserved_name : _root_.Array _root_.String := #[]
  visibility : _root_.Option google.protobuf.SymbolVisibility := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.EnumDescriptorProto.«Default.Value» : google.protobuf.EnumDescriptorProto :=
  {
    name := _root_.Option.none
    value := #[]
    options := _root_.Option.none
    reserved_range := #[]
    reserved_name := #[]
    visibility := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.EnumDescriptorProto.instInhabited? : _root_.Inhabited google.protobuf.EnumDescriptorProto :=
  ⟨google.protobuf.EnumDescriptorProto.«Default.Value»⟩

end

mutual

partial def google.protobuf.EnumDescriptorProto.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 6
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.name) msg
  let msg ← if val.value.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 2 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.EnumValueDescriptorProto.toMessageWithOptions options)) val.value) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.EnumOptions.toMessageWithOptions options)) val.options) msg
  let msg ← if val.reserved_range.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 4 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.EnumDescriptorProto.EnumReservedRange.toMessageWithOptions options)) val.reserved_range) msg
  let msg ← if val.reserved_name.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 5 (_root_.Array.mapM Protobuf.Encoding.ProtoVal.ofString val.reserved_name) msg
  let msg ← Protobuf.Encoding.Generated.setOption 6 (_root_.Option.mapM google.protobuf.SymbolVisibility.builder val.visibility) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.EnumDescriptorProto.toMessage : google.protobuf.EnumDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.EnumDescriptorProto.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.EnumDescriptorProto.builder : google.protobuf.EnumDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.EnumDescriptorProto.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.EnumDescriptorProto.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.EnumDescriptorProto) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumDescriptorProto := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.EnumDescriptorProto × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.EnumDescriptorProto × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 1
        return ({ st with name := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.EnumValueDescriptorProto.decoderRepWithOptions options depth recordMsg 2
        return ({ st with value := st.value ++ values }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.EnumOptions.«_pb$decodeInto» options depth recordMsg 3 st.options
        return ({ st with options := value }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.EnumDescriptorProto.EnumReservedRange.decoderRepWithOptions options depth recordMsg 4
        return ({ st with reserved_range := st.reserved_range ++ values }, seen)) unknown
    else if r.fieldNum == 5 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← Protobuf.Encoding.Message.getExpandedString recordMsg 5
        return ({ st with reserved_name := st.reserved_name ++ values }, seen)) unknown
    else if r.fieldNum == 6 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.SymbolVisibility.decoder? recordMsg 6
        return ({ st with visibility := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.EnumDescriptorProto.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumDescriptorProto := fun options depth =>
  google.protobuf.EnumDescriptorProto.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.EnumDescriptorProto.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumDescriptorProto :=
  google.protobuf.EnumDescriptorProto.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.EnumDescriptorProto.merge : google.protobuf.EnumDescriptorProto → google.protobuf.EnumDescriptorProto → google.protobuf.EnumDescriptorProto := fun a b =>
  {
    name := b.name <|> a.name
    value := a.value ++ b.value
    options := Protobuf.Encoding.Generated.mergeOption google.protobuf.EnumOptions.merge a.options b.options
    reserved_range := a.reserved_range ++ b.reserved_range
    reserved_name := a.reserved_name ++ b.reserved_name
    visibility := b.visibility <|> a.visibility
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.EnumDescriptorProto.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.EnumDescriptorProto) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.EnumDescriptorProto.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.EnumDescriptorProto.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.EnumDescriptorProto) :=
  google.protobuf.EnumDescriptorProto.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.EnumDescriptorProto.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.EnumDescriptorProto) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.EnumDescriptorProto.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.EnumDescriptorProto.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.EnumDescriptorProto) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.EnumDescriptorProto.fromMessage

partial def google.protobuf.EnumDescriptorProto.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.EnumDescriptorProto.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.EnumDescriptorProto.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.EnumDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.EnumDescriptorProto.toMessageWithOptions options x))

partial def google.protobuf.EnumDescriptorProto.encode : google.protobuf.EnumDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.EnumDescriptorProto.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.EnumDescriptorProto.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumDescriptorProto := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.EnumDescriptorProto.fromMessageWithOptions options 0 msg

partial def google.protobuf.EnumDescriptorProto.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.EnumDescriptorProto :=
  google.protobuf.EnumDescriptorProto.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.EnumDescriptorProto.nameD (m : google.protobuf.EnumDescriptorProto) : _root_.String :=
  m.name.getD _root_.Inhabited.default

partial def google.protobuf.EnumDescriptorProto.optionsD (m : google.protobuf.EnumDescriptorProto) : google.protobuf.EnumOptions :=
  m.options.getD _root_.Inhabited.default

partial def google.protobuf.EnumDescriptorProto.visibilityD (m : google.protobuf.EnumDescriptorProto) : google.protobuf.SymbolVisibility :=
  m.visibility.getD _root_.Inhabited.default

end

def google.protobuf.EnumDescriptorProto.has_name (m : google.protobuf.EnumDescriptorProto) : _root_.Bool :=
  m.name.isSome

def google.protobuf.EnumDescriptorProto.has_value (m : google.protobuf.EnumDescriptorProto) : _root_.Bool :=
  !m.value.isEmpty

def google.protobuf.EnumDescriptorProto.has_options (m : google.protobuf.EnumDescriptorProto) : _root_.Bool :=
  m.options.isSome

def google.protobuf.EnumDescriptorProto.has_reserved_range (m : google.protobuf.EnumDescriptorProto) : _root_.Bool :=
  !m.reserved_range.isEmpty

def google.protobuf.EnumDescriptorProto.has_reserved_name (m : google.protobuf.EnumDescriptorProto) : _root_.Bool :=
  !m.reserved_name.isEmpty

def google.protobuf.EnumDescriptorProto.has_visibility (m : google.protobuf.EnumDescriptorProto) : _root_.Bool :=
  m.visibility.isSome

structure google.protobuf.ExtensionRangeOptions.Declaration where
  number : _root_.Option _root_.Int32 := _root_.Option.none
  full_name : _root_.Option _root_.String := _root_.Option.none
  type : _root_.Option _root_.String := _root_.Option.none
  reserved : _root_.Option _root_.Bool := _root_.Option.none
  repeated : _root_.Option _root_.Bool := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.ExtensionRangeOptions.Declaration.«Default.Value» : google.protobuf.ExtensionRangeOptions.Declaration :=
  {
    number := _root_.Option.none
    full_name := _root_.Option.none
    type := _root_.Option.none
    reserved := _root_.Option.none
    repeated := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.ExtensionRangeOptions.Declaration.instInhabited? : _root_.Inhabited google.protobuf.ExtensionRangeOptions.Declaration :=
  ⟨google.protobuf.ExtensionRangeOptions.Declaration.«Default.Value»⟩

end

mutual

partial def google.protobuf.ExtensionRangeOptions.Declaration.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.ExtensionRangeOptions.Declaration → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 5
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.number) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.full_name) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.type) msg
  let msg ← Protobuf.Encoding.Generated.setOption 5 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.reserved) msg
  let msg ← Protobuf.Encoding.Generated.setOption 6 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.repeated) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.ExtensionRangeOptions.Declaration.toMessage : google.protobuf.ExtensionRangeOptions.Declaration → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.ExtensionRangeOptions.Declaration.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.ExtensionRangeOptions.Declaration.builder : google.protobuf.ExtensionRangeOptions.Declaration → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.ExtensionRangeOptions.Declaration.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.ExtensionRangeOptions.Declaration.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.ExtensionRangeOptions.Declaration) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ExtensionRangeOptions.Declaration := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.ExtensionRangeOptions.Declaration × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.ExtensionRangeOptions.Declaration × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 1
        return ({ st with number := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 2
        return ({ st with full_name := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 3
        return ({ st with type := value? }, seen)) unknown
    else if r.fieldNum == 5 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 5
        return ({ st with reserved := value? }, seen)) unknown
    else if r.fieldNum == 6 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 6
        return ({ st with repeated := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.ExtensionRangeOptions.Declaration.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ExtensionRangeOptions.Declaration := fun options depth =>
  google.protobuf.ExtensionRangeOptions.Declaration.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.ExtensionRangeOptions.Declaration.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ExtensionRangeOptions.Declaration :=
  google.protobuf.ExtensionRangeOptions.Declaration.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.ExtensionRangeOptions.Declaration.merge : google.protobuf.ExtensionRangeOptions.Declaration → google.protobuf.ExtensionRangeOptions.Declaration → google.protobuf.ExtensionRangeOptions.Declaration := fun a b =>
  {
    number := b.number <|> a.number
    full_name := b.full_name <|> a.full_name
    type := b.type <|> a.type
    reserved := b.reserved <|> a.reserved
    repeated := b.repeated <|> a.repeated
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.ExtensionRangeOptions.Declaration.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.ExtensionRangeOptions.Declaration) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.ExtensionRangeOptions.Declaration.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.ExtensionRangeOptions.Declaration.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.ExtensionRangeOptions.Declaration) :=
  google.protobuf.ExtensionRangeOptions.Declaration.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.ExtensionRangeOptions.Declaration.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.ExtensionRangeOptions.Declaration) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.ExtensionRangeOptions.Declaration.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.ExtensionRangeOptions.Declaration.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.ExtensionRangeOptions.Declaration) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.ExtensionRangeOptions.Declaration.fromMessage

partial def google.protobuf.ExtensionRangeOptions.Declaration.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.ExtensionRangeOptions.Declaration → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.ExtensionRangeOptions.Declaration.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.ExtensionRangeOptions.Declaration.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.ExtensionRangeOptions.Declaration → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.ExtensionRangeOptions.Declaration.toMessageWithOptions options x))

partial def google.protobuf.ExtensionRangeOptions.Declaration.encode : google.protobuf.ExtensionRangeOptions.Declaration → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.ExtensionRangeOptions.Declaration.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.ExtensionRangeOptions.Declaration.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ExtensionRangeOptions.Declaration := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.ExtensionRangeOptions.Declaration.fromMessageWithOptions options 0 msg

partial def google.protobuf.ExtensionRangeOptions.Declaration.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ExtensionRangeOptions.Declaration :=
  google.protobuf.ExtensionRangeOptions.Declaration.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.ExtensionRangeOptions.Declaration.numberD (m : google.protobuf.ExtensionRangeOptions.Declaration) : _root_.Int32 :=
  m.number.getD _root_.Inhabited.default

partial def google.protobuf.ExtensionRangeOptions.Declaration.full_nameD (m : google.protobuf.ExtensionRangeOptions.Declaration) : _root_.String :=
  m.full_name.getD _root_.Inhabited.default

partial def google.protobuf.ExtensionRangeOptions.Declaration.typeD (m : google.protobuf.ExtensionRangeOptions.Declaration) : _root_.String :=
  m.type.getD _root_.Inhabited.default

partial def google.protobuf.ExtensionRangeOptions.Declaration.reservedD (m : google.protobuf.ExtensionRangeOptions.Declaration) : _root_.Bool :=
  m.reserved.getD _root_.Inhabited.default

partial def google.protobuf.ExtensionRangeOptions.Declaration.repeatedD (m : google.protobuf.ExtensionRangeOptions.Declaration) : _root_.Bool :=
  m.repeated.getD _root_.Inhabited.default

end

def google.protobuf.ExtensionRangeOptions.Declaration.has_number (m : google.protobuf.ExtensionRangeOptions.Declaration) : _root_.Bool :=
  m.number.isSome

def google.protobuf.ExtensionRangeOptions.Declaration.has_full_name (m : google.protobuf.ExtensionRangeOptions.Declaration) : _root_.Bool :=
  m.full_name.isSome

def google.protobuf.ExtensionRangeOptions.Declaration.has_type (m : google.protobuf.ExtensionRangeOptions.Declaration) : _root_.Bool :=
  m.type.isSome

def google.protobuf.ExtensionRangeOptions.Declaration.has_reserved (m : google.protobuf.ExtensionRangeOptions.Declaration) : _root_.Bool :=
  m.reserved.isSome

def google.protobuf.ExtensionRangeOptions.Declaration.has_repeated (m : google.protobuf.ExtensionRangeOptions.Declaration) : _root_.Bool :=
  m.repeated.isSome

structure google.protobuf.ExtensionRangeOptions where
  uninterpreted_option : _root_.Array google.protobuf.UninterpretedOption := #[]
  declaration : _root_.Array google.protobuf.ExtensionRangeOptions.Declaration := #[]
  features : _root_.Option google.protobuf.FeatureSet := _root_.Option.none
  verification : _root_.Option google.protobuf.ExtensionRangeOptions.VerificationState := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.ExtensionRangeOptions.«Default.Value» : google.protobuf.ExtensionRangeOptions :=
  {
    uninterpreted_option := #[]
    declaration := #[]
    features := _root_.Option.none
    verification := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.ExtensionRangeOptions.instInhabited? : _root_.Inhabited google.protobuf.ExtensionRangeOptions :=
  ⟨google.protobuf.ExtensionRangeOptions.«Default.Value»⟩

end

mutual

partial def google.protobuf.ExtensionRangeOptions.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.ExtensionRangeOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 4
  let msg ← if val.uninterpreted_option.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 999 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.UninterpretedOption.toMessageWithOptions options)) val.uninterpreted_option) msg
  let msg ← if val.declaration.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 2 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.ExtensionRangeOptions.Declaration.toMessageWithOptions options)) val.declaration) msg
  let msg ← Protobuf.Encoding.Generated.setOption 50 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FeatureSet.toMessageWithOptions options)) val.features) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM google.protobuf.ExtensionRangeOptions.VerificationState.builder val.verification) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.ExtensionRangeOptions.toMessage : google.protobuf.ExtensionRangeOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.ExtensionRangeOptions.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.ExtensionRangeOptions.builder : google.protobuf.ExtensionRangeOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.ExtensionRangeOptions.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.ExtensionRangeOptions.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.ExtensionRangeOptions) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ExtensionRangeOptions := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.ExtensionRangeOptions × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.ExtensionRangeOptions × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 999 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.UninterpretedOption.decoderRepWithOptions options depth recordMsg 999
        return ({ st with uninterpreted_option := st.uninterpreted_option ++ values }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.ExtensionRangeOptions.Declaration.decoderRepWithOptions options depth recordMsg 2
        return ({ st with declaration := st.declaration ++ values }, seen)) unknown
    else if r.fieldNum == 50 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSet.«_pb$decodeInto» options depth recordMsg 50 st.features
        return ({ st with features := value }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.ExtensionRangeOptions.VerificationState.decoder? recordMsg 3
        return ({ st with verification := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.ExtensionRangeOptions.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ExtensionRangeOptions := fun options depth =>
  google.protobuf.ExtensionRangeOptions.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.ExtensionRangeOptions.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ExtensionRangeOptions :=
  google.protobuf.ExtensionRangeOptions.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.ExtensionRangeOptions.merge : google.protobuf.ExtensionRangeOptions → google.protobuf.ExtensionRangeOptions → google.protobuf.ExtensionRangeOptions := fun a b =>
  {
    uninterpreted_option := a.uninterpreted_option ++ b.uninterpreted_option
    declaration := a.declaration ++ b.declaration
    features := Protobuf.Encoding.Generated.mergeOption google.protobuf.FeatureSet.merge a.features b.features
    verification := b.verification <|> a.verification
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.ExtensionRangeOptions.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.ExtensionRangeOptions) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.ExtensionRangeOptions.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.ExtensionRangeOptions.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.ExtensionRangeOptions) :=
  google.protobuf.ExtensionRangeOptions.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.ExtensionRangeOptions.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.ExtensionRangeOptions) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.ExtensionRangeOptions.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.ExtensionRangeOptions.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.ExtensionRangeOptions) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.ExtensionRangeOptions.fromMessage

partial def google.protobuf.ExtensionRangeOptions.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.ExtensionRangeOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.ExtensionRangeOptions.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.ExtensionRangeOptions.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.ExtensionRangeOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.ExtensionRangeOptions.toMessageWithOptions options x))

partial def google.protobuf.ExtensionRangeOptions.encode : google.protobuf.ExtensionRangeOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.ExtensionRangeOptions.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.ExtensionRangeOptions.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ExtensionRangeOptions := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.ExtensionRangeOptions.fromMessageWithOptions options 0 msg

partial def google.protobuf.ExtensionRangeOptions.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ExtensionRangeOptions :=
  google.protobuf.ExtensionRangeOptions.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.ExtensionRangeOptions.featuresD (m : google.protobuf.ExtensionRangeOptions) : google.protobuf.FeatureSet :=
  m.features.getD _root_.Inhabited.default

partial def google.protobuf.ExtensionRangeOptions.verificationD (m : google.protobuf.ExtensionRangeOptions) : google.protobuf.ExtensionRangeOptions.VerificationState :=
  m.verification.getD _root_.Inhabited.default

end

def google.protobuf.ExtensionRangeOptions.has_uninterpreted_option (m : google.protobuf.ExtensionRangeOptions) : _root_.Bool :=
  !m.uninterpreted_option.isEmpty

def google.protobuf.ExtensionRangeOptions.has_declaration (m : google.protobuf.ExtensionRangeOptions) : _root_.Bool :=
  !m.declaration.isEmpty

def google.protobuf.ExtensionRangeOptions.has_features (m : google.protobuf.ExtensionRangeOptions) : _root_.Bool :=
  m.features.isSome

def google.protobuf.ExtensionRangeOptions.has_verification (m : google.protobuf.ExtensionRangeOptions) : _root_.Bool :=
  m.verification.isSome

structure google.protobuf.DescriptorProto.ExtensionRange where
  start : _root_.Option _root_.Int32 := _root_.Option.none
  «end» : _root_.Option _root_.Int32 := _root_.Option.none
  options : _root_.Option google.protobuf.ExtensionRangeOptions := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.DescriptorProto.ExtensionRange.«Default.Value» : google.protobuf.DescriptorProto.ExtensionRange :=
  {
    start := _root_.Option.none
    «end» := _root_.Option.none
    options := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.DescriptorProto.ExtensionRange.instInhabited? : _root_.Inhabited google.protobuf.DescriptorProto.ExtensionRange :=
  ⟨google.protobuf.DescriptorProto.ExtensionRange.«Default.Value»⟩

end

mutual

partial def google.protobuf.DescriptorProto.ExtensionRange.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.DescriptorProto.ExtensionRange → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 3
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.start) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.«end») msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.ExtensionRangeOptions.toMessageWithOptions options)) val.options) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.DescriptorProto.ExtensionRange.toMessage : google.protobuf.DescriptorProto.ExtensionRange → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.DescriptorProto.ExtensionRange.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.DescriptorProto.ExtensionRange.builder : google.protobuf.DescriptorProto.ExtensionRange → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.DescriptorProto.ExtensionRange.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.DescriptorProto.ExtensionRange.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.DescriptorProto.ExtensionRange) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto.ExtensionRange := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.DescriptorProto.ExtensionRange × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.DescriptorProto.ExtensionRange × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 1
        return ({ st with start := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 2
        return ({ st with «end» := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.ExtensionRangeOptions.«_pb$decodeInto» options depth recordMsg 3 st.options
        return ({ st with options := value }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.DescriptorProto.ExtensionRange.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto.ExtensionRange := fun options depth =>
  google.protobuf.DescriptorProto.ExtensionRange.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.DescriptorProto.ExtensionRange.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto.ExtensionRange :=
  google.protobuf.DescriptorProto.ExtensionRange.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.DescriptorProto.ExtensionRange.merge : google.protobuf.DescriptorProto.ExtensionRange → google.protobuf.DescriptorProto.ExtensionRange → google.protobuf.DescriptorProto.ExtensionRange := fun a b =>
  {
    start := b.start <|> a.start
    «end» := b.«end» <|> a.«end»
    options := Protobuf.Encoding.Generated.mergeOption google.protobuf.ExtensionRangeOptions.merge a.options b.options
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.DescriptorProto.ExtensionRange.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.DescriptorProto.ExtensionRange) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.DescriptorProto.ExtensionRange.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.DescriptorProto.ExtensionRange.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.DescriptorProto.ExtensionRange) :=
  google.protobuf.DescriptorProto.ExtensionRange.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.DescriptorProto.ExtensionRange.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.DescriptorProto.ExtensionRange) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.DescriptorProto.ExtensionRange.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.DescriptorProto.ExtensionRange.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.DescriptorProto.ExtensionRange) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.DescriptorProto.ExtensionRange.fromMessage

partial def google.protobuf.DescriptorProto.ExtensionRange.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.DescriptorProto.ExtensionRange → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.DescriptorProto.ExtensionRange.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.DescriptorProto.ExtensionRange.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.DescriptorProto.ExtensionRange → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.DescriptorProto.ExtensionRange.toMessageWithOptions options x))

partial def google.protobuf.DescriptorProto.ExtensionRange.encode : google.protobuf.DescriptorProto.ExtensionRange → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.DescriptorProto.ExtensionRange.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.DescriptorProto.ExtensionRange.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto.ExtensionRange := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.DescriptorProto.ExtensionRange.fromMessageWithOptions options 0 msg

partial def google.protobuf.DescriptorProto.ExtensionRange.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto.ExtensionRange :=
  google.protobuf.DescriptorProto.ExtensionRange.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.DescriptorProto.ExtensionRange.startD (m : google.protobuf.DescriptorProto.ExtensionRange) : _root_.Int32 :=
  m.start.getD _root_.Inhabited.default

partial def google.protobuf.DescriptorProto.ExtensionRange.endD (m : google.protobuf.DescriptorProto.ExtensionRange) : _root_.Int32 :=
  m.«end».getD _root_.Inhabited.default

partial def google.protobuf.DescriptorProto.ExtensionRange.optionsD (m : google.protobuf.DescriptorProto.ExtensionRange) : google.protobuf.ExtensionRangeOptions :=
  m.options.getD _root_.Inhabited.default

end

def google.protobuf.DescriptorProto.ExtensionRange.has_start (m : google.protobuf.DescriptorProto.ExtensionRange) : _root_.Bool :=
  m.start.isSome

def google.protobuf.DescriptorProto.ExtensionRange.has_end (m : google.protobuf.DescriptorProto.ExtensionRange) : _root_.Bool :=
  m.«end».isSome

def google.protobuf.DescriptorProto.ExtensionRange.has_options (m : google.protobuf.DescriptorProto.ExtensionRange) : _root_.Bool :=
  m.options.isSome

structure google.protobuf.OneofOptions where
  features : _root_.Option google.protobuf.FeatureSet := _root_.Option.none
  uninterpreted_option : _root_.Array google.protobuf.UninterpretedOption := #[]
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.OneofOptions.«Default.Value» : google.protobuf.OneofOptions :=
  {
    features := _root_.Option.none
    uninterpreted_option := #[]
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.OneofOptions.instInhabited? : _root_.Inhabited google.protobuf.OneofOptions :=
  ⟨google.protobuf.OneofOptions.«Default.Value»⟩

end

mutual

partial def google.protobuf.OneofOptions.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.OneofOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 2
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FeatureSet.toMessageWithOptions options)) val.features) msg
  let msg ← if val.uninterpreted_option.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 999 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.UninterpretedOption.toMessageWithOptions options)) val.uninterpreted_option) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.OneofOptions.toMessage : google.protobuf.OneofOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.OneofOptions.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.OneofOptions.builder : google.protobuf.OneofOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.OneofOptions.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.OneofOptions.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.OneofOptions) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.OneofOptions := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.OneofOptions × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.OneofOptions × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSet.«_pb$decodeInto» options depth recordMsg 1 st.features
        return ({ st with features := value }, seen)) unknown
    else if r.fieldNum == 999 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.UninterpretedOption.decoderRepWithOptions options depth recordMsg 999
        return ({ st with uninterpreted_option := st.uninterpreted_option ++ values }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.OneofOptions.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.OneofOptions := fun options depth =>
  google.protobuf.OneofOptions.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.OneofOptions.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.OneofOptions :=
  google.protobuf.OneofOptions.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.OneofOptions.merge : google.protobuf.OneofOptions → google.protobuf.OneofOptions → google.protobuf.OneofOptions := fun a b =>
  {
    features := Protobuf.Encoding.Generated.mergeOption google.protobuf.FeatureSet.merge a.features b.features
    uninterpreted_option := a.uninterpreted_option ++ b.uninterpreted_option
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.OneofOptions.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.OneofOptions) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.OneofOptions.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.OneofOptions.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.OneofOptions) :=
  google.protobuf.OneofOptions.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.OneofOptions.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.OneofOptions) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.OneofOptions.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.OneofOptions.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.OneofOptions) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.OneofOptions.fromMessage

partial def google.protobuf.OneofOptions.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.OneofOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.OneofOptions.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.OneofOptions.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.OneofOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.OneofOptions.toMessageWithOptions options x))

partial def google.protobuf.OneofOptions.encode : google.protobuf.OneofOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.OneofOptions.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.OneofOptions.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.OneofOptions := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.OneofOptions.fromMessageWithOptions options 0 msg

partial def google.protobuf.OneofOptions.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.OneofOptions :=
  google.protobuf.OneofOptions.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.OneofOptions.featuresD (m : google.protobuf.OneofOptions) : google.protobuf.FeatureSet :=
  m.features.getD _root_.Inhabited.default

end

def google.protobuf.OneofOptions.has_features (m : google.protobuf.OneofOptions) : _root_.Bool :=
  m.features.isSome

def google.protobuf.OneofOptions.has_uninterpreted_option (m : google.protobuf.OneofOptions) : _root_.Bool :=
  !m.uninterpreted_option.isEmpty

structure google.protobuf.OneofDescriptorProto where
  name : _root_.Option _root_.String := _root_.Option.none
  options : _root_.Option google.protobuf.OneofOptions := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.OneofDescriptorProto.«Default.Value» : google.protobuf.OneofDescriptorProto :=
  {
    name := _root_.Option.none
    options := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.OneofDescriptorProto.instInhabited? : _root_.Inhabited google.protobuf.OneofDescriptorProto :=
  ⟨google.protobuf.OneofDescriptorProto.«Default.Value»⟩

end

mutual

partial def google.protobuf.OneofDescriptorProto.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.OneofDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 2
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.name) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.OneofOptions.toMessageWithOptions options)) val.options) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.OneofDescriptorProto.toMessage : google.protobuf.OneofDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.OneofDescriptorProto.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.OneofDescriptorProto.builder : google.protobuf.OneofDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.OneofDescriptorProto.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.OneofDescriptorProto.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.OneofDescriptorProto) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.OneofDescriptorProto := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.OneofDescriptorProto × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.OneofDescriptorProto × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 1
        return ({ st with name := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.OneofOptions.«_pb$decodeInto» options depth recordMsg 2 st.options
        return ({ st with options := value }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.OneofDescriptorProto.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.OneofDescriptorProto := fun options depth =>
  google.protobuf.OneofDescriptorProto.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.OneofDescriptorProto.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.OneofDescriptorProto :=
  google.protobuf.OneofDescriptorProto.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.OneofDescriptorProto.merge : google.protobuf.OneofDescriptorProto → google.protobuf.OneofDescriptorProto → google.protobuf.OneofDescriptorProto := fun a b =>
  {
    name := b.name <|> a.name
    options := Protobuf.Encoding.Generated.mergeOption google.protobuf.OneofOptions.merge a.options b.options
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.OneofDescriptorProto.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.OneofDescriptorProto) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.OneofDescriptorProto.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.OneofDescriptorProto.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.OneofDescriptorProto) :=
  google.protobuf.OneofDescriptorProto.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.OneofDescriptorProto.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.OneofDescriptorProto) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.OneofDescriptorProto.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.OneofDescriptorProto.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.OneofDescriptorProto) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.OneofDescriptorProto.fromMessage

partial def google.protobuf.OneofDescriptorProto.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.OneofDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.OneofDescriptorProto.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.OneofDescriptorProto.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.OneofDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.OneofDescriptorProto.toMessageWithOptions options x))

partial def google.protobuf.OneofDescriptorProto.encode : google.protobuf.OneofDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.OneofDescriptorProto.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.OneofDescriptorProto.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.OneofDescriptorProto := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.OneofDescriptorProto.fromMessageWithOptions options 0 msg

partial def google.protobuf.OneofDescriptorProto.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.OneofDescriptorProto :=
  google.protobuf.OneofDescriptorProto.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.OneofDescriptorProto.nameD (m : google.protobuf.OneofDescriptorProto) : _root_.String :=
  m.name.getD _root_.Inhabited.default

partial def google.protobuf.OneofDescriptorProto.optionsD (m : google.protobuf.OneofDescriptorProto) : google.protobuf.OneofOptions :=
  m.options.getD _root_.Inhabited.default

end

def google.protobuf.OneofDescriptorProto.has_name (m : google.protobuf.OneofDescriptorProto) : _root_.Bool :=
  m.name.isSome

def google.protobuf.OneofDescriptorProto.has_options (m : google.protobuf.OneofDescriptorProto) : _root_.Bool :=
  m.options.isSome

structure google.protobuf.MessageOptions where
  message_set_wire_format : _root_.Option _root_.Bool := _root_.Option.none
  no_standard_descriptor_accessor : _root_.Option _root_.Bool := _root_.Option.none
  deprecated : _root_.Option _root_.Bool := _root_.Option.none
  map_entry : _root_.Option _root_.Bool := _root_.Option.none
  deprecated_legacy_json_field_conflicts : _root_.Option _root_.Bool := _root_.Option.none
  features : _root_.Option google.protobuf.FeatureSet := _root_.Option.none
  uninterpreted_option : _root_.Array google.protobuf.UninterpretedOption := #[]
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.MessageOptions.«Default.Value» : google.protobuf.MessageOptions :=
  {
    message_set_wire_format := _root_.Option.none
    no_standard_descriptor_accessor := _root_.Option.none
    deprecated := _root_.Option.none
    map_entry := _root_.Option.none
    deprecated_legacy_json_field_conflicts := _root_.Option.none
    features := _root_.Option.none
    uninterpreted_option := #[]
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.MessageOptions.instInhabited? : _root_.Inhabited google.protobuf.MessageOptions :=
  ⟨google.protobuf.MessageOptions.«Default.Value»⟩

end

mutual

partial def google.protobuf.MessageOptions.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.MessageOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 7
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.message_set_wire_format) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.no_standard_descriptor_accessor) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.deprecated) msg
  let msg ← Protobuf.Encoding.Generated.setOption 7 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.map_entry) msg
  let msg ← Protobuf.Encoding.Generated.setOption 11 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.deprecated_legacy_json_field_conflicts) msg
  let msg ← Protobuf.Encoding.Generated.setOption 12 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FeatureSet.toMessageWithOptions options)) val.features) msg
  let msg ← if val.uninterpreted_option.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 999 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.UninterpretedOption.toMessageWithOptions options)) val.uninterpreted_option) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.MessageOptions.toMessage : google.protobuf.MessageOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.MessageOptions.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.MessageOptions.builder : google.protobuf.MessageOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.MessageOptions.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.MessageOptions.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.MessageOptions) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MessageOptions := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.MessageOptions × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.MessageOptions × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 1
        return ({ st with message_set_wire_format := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 2
        return ({ st with no_standard_descriptor_accessor := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 3
        return ({ st with deprecated := value? }, seen)) unknown
    else if r.fieldNum == 7 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 7
        return ({ st with map_entry := value? }, seen)) unknown
    else if r.fieldNum == 11 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 11
        return ({ st with deprecated_legacy_json_field_conflicts := value? }, seen)) unknown
    else if r.fieldNum == 12 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSet.«_pb$decodeInto» options depth recordMsg 12 st.features
        return ({ st with features := value }, seen)) unknown
    else if r.fieldNum == 999 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.UninterpretedOption.decoderRepWithOptions options depth recordMsg 999
        return ({ st with uninterpreted_option := st.uninterpreted_option ++ values }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.MessageOptions.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MessageOptions := fun options depth =>
  google.protobuf.MessageOptions.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.MessageOptions.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MessageOptions :=
  google.protobuf.MessageOptions.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.MessageOptions.merge : google.protobuf.MessageOptions → google.protobuf.MessageOptions → google.protobuf.MessageOptions := fun a b =>
  {
    message_set_wire_format := b.message_set_wire_format <|> a.message_set_wire_format
    no_standard_descriptor_accessor := b.no_standard_descriptor_accessor <|> a.no_standard_descriptor_accessor
    deprecated := b.deprecated <|> a.deprecated
    map_entry := b.map_entry <|> a.map_entry
    deprecated_legacy_json_field_conflicts := b.deprecated_legacy_json_field_conflicts <|> a.deprecated_legacy_json_field_conflicts
    features := Protobuf.Encoding.Generated.mergeOption google.protobuf.FeatureSet.merge a.features b.features
    uninterpreted_option := a.uninterpreted_option ++ b.uninterpreted_option
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.MessageOptions.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.MessageOptions) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.MessageOptions.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.MessageOptions.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.MessageOptions) :=
  google.protobuf.MessageOptions.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.MessageOptions.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.MessageOptions) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.MessageOptions.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.MessageOptions.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.MessageOptions) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.MessageOptions.fromMessage

partial def google.protobuf.MessageOptions.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.MessageOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.MessageOptions.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.MessageOptions.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.MessageOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.MessageOptions.toMessageWithOptions options x))

partial def google.protobuf.MessageOptions.encode : google.protobuf.MessageOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.MessageOptions.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.MessageOptions.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MessageOptions := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.MessageOptions.fromMessageWithOptions options 0 msg

partial def google.protobuf.MessageOptions.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MessageOptions :=
  google.protobuf.MessageOptions.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.MessageOptions.message_set_wire_formatD (m : google.protobuf.MessageOptions) : _root_.Bool :=
  m.message_set_wire_format.getD _root_.Inhabited.default

partial def google.protobuf.MessageOptions.no_standard_descriptor_accessorD (m : google.protobuf.MessageOptions) : _root_.Bool :=
  m.no_standard_descriptor_accessor.getD _root_.Inhabited.default

partial def google.protobuf.MessageOptions.deprecatedD (m : google.protobuf.MessageOptions) : _root_.Bool :=
  m.deprecated.getD _root_.Inhabited.default

partial def google.protobuf.MessageOptions.map_entryD (m : google.protobuf.MessageOptions) : _root_.Bool :=
  m.map_entry.getD _root_.Inhabited.default

partial def google.protobuf.MessageOptions.deprecated_legacy_json_field_conflictsD (m : google.protobuf.MessageOptions) : _root_.Bool :=
  m.deprecated_legacy_json_field_conflicts.getD _root_.Inhabited.default

partial def google.protobuf.MessageOptions.featuresD (m : google.protobuf.MessageOptions) : google.protobuf.FeatureSet :=
  m.features.getD _root_.Inhabited.default

end

def google.protobuf.MessageOptions.has_message_set_wire_format (m : google.protobuf.MessageOptions) : _root_.Bool :=
  m.message_set_wire_format.isSome

def google.protobuf.MessageOptions.has_no_standard_descriptor_accessor (m : google.protobuf.MessageOptions) : _root_.Bool :=
  m.no_standard_descriptor_accessor.isSome

def google.protobuf.MessageOptions.has_deprecated (m : google.protobuf.MessageOptions) : _root_.Bool :=
  m.deprecated.isSome

def google.protobuf.MessageOptions.has_map_entry (m : google.protobuf.MessageOptions) : _root_.Bool :=
  m.map_entry.isSome

def google.protobuf.MessageOptions.has_deprecated_legacy_json_field_conflicts (m : google.protobuf.MessageOptions) : _root_.Bool :=
  m.deprecated_legacy_json_field_conflicts.isSome

def google.protobuf.MessageOptions.has_features (m : google.protobuf.MessageOptions) : _root_.Bool :=
  m.features.isSome

def google.protobuf.MessageOptions.has_uninterpreted_option (m : google.protobuf.MessageOptions) : _root_.Bool :=
  !m.uninterpreted_option.isEmpty

attribute [deprecated "protobuf: deprecated field" (since := "schema")] google.protobuf.MessageOptions.deprecated_legacy_json_field_conflicts

structure google.protobuf.DescriptorProto.ReservedRange where
  start : _root_.Option _root_.Int32 := _root_.Option.none
  «end» : _root_.Option _root_.Int32 := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.DescriptorProto.ReservedRange.«Default.Value» : google.protobuf.DescriptorProto.ReservedRange :=
  {
    start := _root_.Option.none
    «end» := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.DescriptorProto.ReservedRange.instInhabited? : _root_.Inhabited google.protobuf.DescriptorProto.ReservedRange :=
  ⟨google.protobuf.DescriptorProto.ReservedRange.«Default.Value»⟩

end

mutual

partial def google.protobuf.DescriptorProto.ReservedRange.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.DescriptorProto.ReservedRange → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 2
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.start) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.«end») msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.DescriptorProto.ReservedRange.toMessage : google.protobuf.DescriptorProto.ReservedRange → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.DescriptorProto.ReservedRange.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.DescriptorProto.ReservedRange.builder : google.protobuf.DescriptorProto.ReservedRange → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.DescriptorProto.ReservedRange.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.DescriptorProto.ReservedRange.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.DescriptorProto.ReservedRange) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto.ReservedRange := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.DescriptorProto.ReservedRange × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.DescriptorProto.ReservedRange × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 1
        return ({ st with start := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 2
        return ({ st with «end» := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.DescriptorProto.ReservedRange.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto.ReservedRange := fun options depth =>
  google.protobuf.DescriptorProto.ReservedRange.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.DescriptorProto.ReservedRange.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto.ReservedRange :=
  google.protobuf.DescriptorProto.ReservedRange.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.DescriptorProto.ReservedRange.merge : google.protobuf.DescriptorProto.ReservedRange → google.protobuf.DescriptorProto.ReservedRange → google.protobuf.DescriptorProto.ReservedRange := fun a b =>
  {
    start := b.start <|> a.start
    «end» := b.«end» <|> a.«end»
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.DescriptorProto.ReservedRange.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.DescriptorProto.ReservedRange) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.DescriptorProto.ReservedRange.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.DescriptorProto.ReservedRange.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.DescriptorProto.ReservedRange) :=
  google.protobuf.DescriptorProto.ReservedRange.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.DescriptorProto.ReservedRange.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.DescriptorProto.ReservedRange) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.DescriptorProto.ReservedRange.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.DescriptorProto.ReservedRange.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.DescriptorProto.ReservedRange) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.DescriptorProto.ReservedRange.fromMessage

partial def google.protobuf.DescriptorProto.ReservedRange.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.DescriptorProto.ReservedRange → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.DescriptorProto.ReservedRange.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.DescriptorProto.ReservedRange.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.DescriptorProto.ReservedRange → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.DescriptorProto.ReservedRange.toMessageWithOptions options x))

partial def google.protobuf.DescriptorProto.ReservedRange.encode : google.protobuf.DescriptorProto.ReservedRange → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.DescriptorProto.ReservedRange.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.DescriptorProto.ReservedRange.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto.ReservedRange := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.DescriptorProto.ReservedRange.fromMessageWithOptions options 0 msg

partial def google.protobuf.DescriptorProto.ReservedRange.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto.ReservedRange :=
  google.protobuf.DescriptorProto.ReservedRange.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.DescriptorProto.ReservedRange.startD (m : google.protobuf.DescriptorProto.ReservedRange) : _root_.Int32 :=
  m.start.getD _root_.Inhabited.default

partial def google.protobuf.DescriptorProto.ReservedRange.endD (m : google.protobuf.DescriptorProto.ReservedRange) : _root_.Int32 :=
  m.«end».getD _root_.Inhabited.default

end

def google.protobuf.DescriptorProto.ReservedRange.has_start (m : google.protobuf.DescriptorProto.ReservedRange) : _root_.Bool :=
  m.start.isSome

def google.protobuf.DescriptorProto.ReservedRange.has_end (m : google.protobuf.DescriptorProto.ReservedRange) : _root_.Bool :=
  m.«end».isSome

structure google.protobuf.DescriptorProto where
  name : _root_.Option _root_.String := _root_.Option.none
  field : _root_.Array google.protobuf.FieldDescriptorProto := #[]
  extension : _root_.Array google.protobuf.FieldDescriptorProto := #[]
  nested_type : _root_.Array google.protobuf.DescriptorProto := #[]
  enum_type : _root_.Array google.protobuf.EnumDescriptorProto := #[]
  extension_range : _root_.Array google.protobuf.DescriptorProto.ExtensionRange := #[]
  oneof_decl : _root_.Array google.protobuf.OneofDescriptorProto := #[]
  options : _root_.Option google.protobuf.MessageOptions := _root_.Option.none
  reserved_range : _root_.Array google.protobuf.DescriptorProto.ReservedRange := #[]
  reserved_name : _root_.Array _root_.String := #[]
  visibility : _root_.Option google.protobuf.SymbolVisibility := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.DescriptorProto.«Default.Value» : google.protobuf.DescriptorProto :=
  {
    name := _root_.Option.none
    field := #[]
    extension := #[]
    nested_type := #[]
    enum_type := #[]
    extension_range := #[]
    oneof_decl := #[]
    options := _root_.Option.none
    reserved_range := #[]
    reserved_name := #[]
    visibility := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.DescriptorProto.instInhabited? : _root_.Inhabited google.protobuf.DescriptorProto :=
  ⟨google.protobuf.DescriptorProto.«Default.Value»⟩

end

mutual

partial def google.protobuf.DescriptorProto.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.DescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 11
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.name) msg
  let msg ← if val.field.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 2 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FieldDescriptorProto.toMessageWithOptions options)) val.field) msg
  let msg ← if val.extension.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 6 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FieldDescriptorProto.toMessageWithOptions options)) val.extension) msg
  let msg ← if val.nested_type.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 3 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.DescriptorProto.toMessageWithOptions options)) val.nested_type) msg
  let msg ← if val.enum_type.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 4 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.EnumDescriptorProto.toMessageWithOptions options)) val.enum_type) msg
  let msg ← if val.extension_range.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 5 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.DescriptorProto.ExtensionRange.toMessageWithOptions options)) val.extension_range) msg
  let msg ← if val.oneof_decl.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 8 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.OneofDescriptorProto.toMessageWithOptions options)) val.oneof_decl) msg
  let msg ← Protobuf.Encoding.Generated.setOption 7 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.MessageOptions.toMessageWithOptions options)) val.options) msg
  let msg ← if val.reserved_range.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 9 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.DescriptorProto.ReservedRange.toMessageWithOptions options)) val.reserved_range) msg
  let msg ← if val.reserved_name.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 10 (_root_.Array.mapM Protobuf.Encoding.ProtoVal.ofString val.reserved_name) msg
  let msg ← Protobuf.Encoding.Generated.setOption 11 (_root_.Option.mapM google.protobuf.SymbolVisibility.builder val.visibility) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.DescriptorProto.toMessage : google.protobuf.DescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.DescriptorProto.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.DescriptorProto.builder : google.protobuf.DescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.DescriptorProto.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.DescriptorProto.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.DescriptorProto) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.DescriptorProto × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.DescriptorProto × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 1
        return ({ st with name := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.FieldDescriptorProto.decoderRepWithOptions options depth recordMsg 2
        return ({ st with field := st.field ++ values }, seen)) unknown
    else if r.fieldNum == 6 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.FieldDescriptorProto.decoderRepWithOptions options depth recordMsg 6
        return ({ st with extension := st.extension ++ values }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.DescriptorProto.decoderRepWithOptions options depth recordMsg 3
        return ({ st with nested_type := st.nested_type ++ values }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.EnumDescriptorProto.decoderRepWithOptions options depth recordMsg 4
        return ({ st with enum_type := st.enum_type ++ values }, seen)) unknown
    else if r.fieldNum == 5 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.DescriptorProto.ExtensionRange.decoderRepWithOptions options depth recordMsg 5
        return ({ st with extension_range := st.extension_range ++ values }, seen)) unknown
    else if r.fieldNum == 8 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.OneofDescriptorProto.decoderRepWithOptions options depth recordMsg 8
        return ({ st with oneof_decl := st.oneof_decl ++ values }, seen)) unknown
    else if r.fieldNum == 7 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.MessageOptions.«_pb$decodeInto» options depth recordMsg 7 st.options
        return ({ st with options := value }, seen)) unknown
    else if r.fieldNum == 9 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.DescriptorProto.ReservedRange.decoderRepWithOptions options depth recordMsg 9
        return ({ st with reserved_range := st.reserved_range ++ values }, seen)) unknown
    else if r.fieldNum == 10 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← Protobuf.Encoding.Message.getExpandedString recordMsg 10
        return ({ st with reserved_name := st.reserved_name ++ values }, seen)) unknown
    else if r.fieldNum == 11 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.SymbolVisibility.decoder? recordMsg 11
        return ({ st with visibility := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.DescriptorProto.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto := fun options depth =>
  google.protobuf.DescriptorProto.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.DescriptorProto.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto :=
  google.protobuf.DescriptorProto.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.DescriptorProto.merge : google.protobuf.DescriptorProto → google.protobuf.DescriptorProto → google.protobuf.DescriptorProto := fun a b =>
  {
    name := b.name <|> a.name
    field := a.field ++ b.field
    extension := a.extension ++ b.extension
    nested_type := a.nested_type ++ b.nested_type
    enum_type := a.enum_type ++ b.enum_type
    extension_range := a.extension_range ++ b.extension_range
    oneof_decl := a.oneof_decl ++ b.oneof_decl
    options := Protobuf.Encoding.Generated.mergeOption google.protobuf.MessageOptions.merge a.options b.options
    reserved_range := a.reserved_range ++ b.reserved_range
    reserved_name := a.reserved_name ++ b.reserved_name
    visibility := b.visibility <|> a.visibility
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.DescriptorProto.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.DescriptorProto) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.DescriptorProto.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.DescriptorProto.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.DescriptorProto) :=
  google.protobuf.DescriptorProto.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.DescriptorProto.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.DescriptorProto) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.DescriptorProto.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.DescriptorProto.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.DescriptorProto) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.DescriptorProto.fromMessage

partial def google.protobuf.DescriptorProto.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.DescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.DescriptorProto.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.DescriptorProto.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.DescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.DescriptorProto.toMessageWithOptions options x))

partial def google.protobuf.DescriptorProto.encode : google.protobuf.DescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.DescriptorProto.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.DescriptorProto.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.DescriptorProto.fromMessageWithOptions options 0 msg

partial def google.protobuf.DescriptorProto.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.DescriptorProto :=
  google.protobuf.DescriptorProto.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.DescriptorProto.nameD (m : google.protobuf.DescriptorProto) : _root_.String :=
  m.name.getD _root_.Inhabited.default

partial def google.protobuf.DescriptorProto.optionsD (m : google.protobuf.DescriptorProto) : google.protobuf.MessageOptions :=
  m.options.getD _root_.Inhabited.default

partial def google.protobuf.DescriptorProto.visibilityD (m : google.protobuf.DescriptorProto) : google.protobuf.SymbolVisibility :=
  m.visibility.getD _root_.Inhabited.default

end

def google.protobuf.DescriptorProto.has_name (m : google.protobuf.DescriptorProto) : _root_.Bool :=
  m.name.isSome

def google.protobuf.DescriptorProto.has_field (m : google.protobuf.DescriptorProto) : _root_.Bool :=
  !m.field.isEmpty

def google.protobuf.DescriptorProto.has_extension (m : google.protobuf.DescriptorProto) : _root_.Bool :=
  !m.extension.isEmpty

def google.protobuf.DescriptorProto.has_nested_type (m : google.protobuf.DescriptorProto) : _root_.Bool :=
  !m.nested_type.isEmpty

def google.protobuf.DescriptorProto.has_enum_type (m : google.protobuf.DescriptorProto) : _root_.Bool :=
  !m.enum_type.isEmpty

def google.protobuf.DescriptorProto.has_extension_range (m : google.protobuf.DescriptorProto) : _root_.Bool :=
  !m.extension_range.isEmpty

def google.protobuf.DescriptorProto.has_oneof_decl (m : google.protobuf.DescriptorProto) : _root_.Bool :=
  !m.oneof_decl.isEmpty

def google.protobuf.DescriptorProto.has_options (m : google.protobuf.DescriptorProto) : _root_.Bool :=
  m.options.isSome

def google.protobuf.DescriptorProto.has_reserved_range (m : google.protobuf.DescriptorProto) : _root_.Bool :=
  !m.reserved_range.isEmpty

def google.protobuf.DescriptorProto.has_reserved_name (m : google.protobuf.DescriptorProto) : _root_.Bool :=
  !m.reserved_name.isEmpty

def google.protobuf.DescriptorProto.has_visibility (m : google.protobuf.DescriptorProto) : _root_.Bool :=
  m.visibility.isSome

structure google.protobuf.MethodOptions where
  deprecated : _root_.Option _root_.Bool := _root_.Option.none
  idempotency_level : _root_.Option google.protobuf.MethodOptions.IdempotencyLevel := _root_.Option.none
  features : _root_.Option google.protobuf.FeatureSet := _root_.Option.none
  uninterpreted_option : _root_.Array google.protobuf.UninterpretedOption := #[]
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.MethodOptions.«Default.Value» : google.protobuf.MethodOptions :=
  {
    deprecated := _root_.Option.none
    idempotency_level := _root_.Option.none
    features := _root_.Option.none
    uninterpreted_option := #[]
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.MethodOptions.instInhabited? : _root_.Inhabited google.protobuf.MethodOptions :=
  ⟨google.protobuf.MethodOptions.«Default.Value»⟩

end

mutual

partial def google.protobuf.MethodOptions.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.MethodOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 4
  let msg ← Protobuf.Encoding.Generated.setOption 33 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.deprecated) msg
  let msg ← Protobuf.Encoding.Generated.setOption 34 (_root_.Option.mapM google.protobuf.MethodOptions.IdempotencyLevel.builder val.idempotency_level) msg
  let msg ← Protobuf.Encoding.Generated.setOption 35 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FeatureSet.toMessageWithOptions options)) val.features) msg
  let msg ← if val.uninterpreted_option.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 999 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.UninterpretedOption.toMessageWithOptions options)) val.uninterpreted_option) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.MethodOptions.toMessage : google.protobuf.MethodOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.MethodOptions.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.MethodOptions.builder : google.protobuf.MethodOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.MethodOptions.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.MethodOptions.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.MethodOptions) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MethodOptions := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.MethodOptions × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.MethodOptions × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 33 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 33
        return ({ st with deprecated := value? }, seen)) unknown
    else if r.fieldNum == 34 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.MethodOptions.IdempotencyLevel.decoder? recordMsg 34
        return ({ st with idempotency_level := value? }, seen)) unknown
    else if r.fieldNum == 35 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSet.«_pb$decodeInto» options depth recordMsg 35 st.features
        return ({ st with features := value }, seen)) unknown
    else if r.fieldNum == 999 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.UninterpretedOption.decoderRepWithOptions options depth recordMsg 999
        return ({ st with uninterpreted_option := st.uninterpreted_option ++ values }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.MethodOptions.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MethodOptions := fun options depth =>
  google.protobuf.MethodOptions.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.MethodOptions.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MethodOptions :=
  google.protobuf.MethodOptions.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.MethodOptions.merge : google.protobuf.MethodOptions → google.protobuf.MethodOptions → google.protobuf.MethodOptions := fun a b =>
  {
    deprecated := b.deprecated <|> a.deprecated
    idempotency_level := b.idempotency_level <|> a.idempotency_level
    features := Protobuf.Encoding.Generated.mergeOption google.protobuf.FeatureSet.merge a.features b.features
    uninterpreted_option := a.uninterpreted_option ++ b.uninterpreted_option
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.MethodOptions.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.MethodOptions) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.MethodOptions.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.MethodOptions.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.MethodOptions) :=
  google.protobuf.MethodOptions.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.MethodOptions.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.MethodOptions) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.MethodOptions.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.MethodOptions.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.MethodOptions) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.MethodOptions.fromMessage

partial def google.protobuf.MethodOptions.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.MethodOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.MethodOptions.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.MethodOptions.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.MethodOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.MethodOptions.toMessageWithOptions options x))

partial def google.protobuf.MethodOptions.encode : google.protobuf.MethodOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.MethodOptions.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.MethodOptions.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MethodOptions := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.MethodOptions.fromMessageWithOptions options 0 msg

partial def google.protobuf.MethodOptions.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MethodOptions :=
  google.protobuf.MethodOptions.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.MethodOptions.deprecatedD (m : google.protobuf.MethodOptions) : _root_.Bool :=
  m.deprecated.getD _root_.Inhabited.default

partial def google.protobuf.MethodOptions.idempotency_levelD (m : google.protobuf.MethodOptions) : google.protobuf.MethodOptions.IdempotencyLevel :=
  m.idempotency_level.getD _root_.Inhabited.default

partial def google.protobuf.MethodOptions.featuresD (m : google.protobuf.MethodOptions) : google.protobuf.FeatureSet :=
  m.features.getD _root_.Inhabited.default

end

def google.protobuf.MethodOptions.has_deprecated (m : google.protobuf.MethodOptions) : _root_.Bool :=
  m.deprecated.isSome

def google.protobuf.MethodOptions.has_idempotency_level (m : google.protobuf.MethodOptions) : _root_.Bool :=
  m.idempotency_level.isSome

def google.protobuf.MethodOptions.has_features (m : google.protobuf.MethodOptions) : _root_.Bool :=
  m.features.isSome

def google.protobuf.MethodOptions.has_uninterpreted_option (m : google.protobuf.MethodOptions) : _root_.Bool :=
  !m.uninterpreted_option.isEmpty

structure google.protobuf.MethodDescriptorProto where
  name : _root_.Option _root_.String := _root_.Option.none
  input_type : _root_.Option _root_.String := _root_.Option.none
  output_type : _root_.Option _root_.String := _root_.Option.none
  options : _root_.Option google.protobuf.MethodOptions := _root_.Option.none
  client_streaming : _root_.Option _root_.Bool := _root_.Option.none
  server_streaming : _root_.Option _root_.Bool := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.MethodDescriptorProto.«Default.Value» : google.protobuf.MethodDescriptorProto :=
  {
    name := _root_.Option.none
    input_type := _root_.Option.none
    output_type := _root_.Option.none
    options := _root_.Option.none
    client_streaming := _root_.Option.none
    server_streaming := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.MethodDescriptorProto.instInhabited? : _root_.Inhabited google.protobuf.MethodDescriptorProto :=
  ⟨google.protobuf.MethodDescriptorProto.«Default.Value»⟩

end

mutual

partial def google.protobuf.MethodDescriptorProto.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.MethodDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 6
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.name) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.input_type) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.output_type) msg
  let msg ← Protobuf.Encoding.Generated.setOption 4 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.MethodOptions.toMessageWithOptions options)) val.options) msg
  let msg ← Protobuf.Encoding.Generated.setOption 5 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.client_streaming) msg
  let msg ← Protobuf.Encoding.Generated.setOption 6 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.server_streaming) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.MethodDescriptorProto.toMessage : google.protobuf.MethodDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.MethodDescriptorProto.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.MethodDescriptorProto.builder : google.protobuf.MethodDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.MethodDescriptorProto.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.MethodDescriptorProto.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.MethodDescriptorProto) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MethodDescriptorProto := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.MethodDescriptorProto × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.MethodDescriptorProto × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 1
        return ({ st with name := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 2
        return ({ st with input_type := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 3
        return ({ st with output_type := value? }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.MethodOptions.«_pb$decodeInto» options depth recordMsg 4 st.options
        return ({ st with options := value }, seen)) unknown
    else if r.fieldNum == 5 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 5
        return ({ st with client_streaming := value? }, seen)) unknown
    else if r.fieldNum == 6 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 6
        return ({ st with server_streaming := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.MethodDescriptorProto.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MethodDescriptorProto := fun options depth =>
  google.protobuf.MethodDescriptorProto.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.MethodDescriptorProto.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MethodDescriptorProto :=
  google.protobuf.MethodDescriptorProto.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.MethodDescriptorProto.merge : google.protobuf.MethodDescriptorProto → google.protobuf.MethodDescriptorProto → google.protobuf.MethodDescriptorProto := fun a b =>
  {
    name := b.name <|> a.name
    input_type := b.input_type <|> a.input_type
    output_type := b.output_type <|> a.output_type
    options := Protobuf.Encoding.Generated.mergeOption google.protobuf.MethodOptions.merge a.options b.options
    client_streaming := b.client_streaming <|> a.client_streaming
    server_streaming := b.server_streaming <|> a.server_streaming
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.MethodDescriptorProto.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.MethodDescriptorProto) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.MethodDescriptorProto.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.MethodDescriptorProto.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.MethodDescriptorProto) :=
  google.protobuf.MethodDescriptorProto.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.MethodDescriptorProto.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.MethodDescriptorProto) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.MethodDescriptorProto.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.MethodDescriptorProto.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.MethodDescriptorProto) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.MethodDescriptorProto.fromMessage

partial def google.protobuf.MethodDescriptorProto.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.MethodDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.MethodDescriptorProto.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.MethodDescriptorProto.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.MethodDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.MethodDescriptorProto.toMessageWithOptions options x))

partial def google.protobuf.MethodDescriptorProto.encode : google.protobuf.MethodDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.MethodDescriptorProto.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.MethodDescriptorProto.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MethodDescriptorProto := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.MethodDescriptorProto.fromMessageWithOptions options 0 msg

partial def google.protobuf.MethodDescriptorProto.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.MethodDescriptorProto :=
  google.protobuf.MethodDescriptorProto.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.MethodDescriptorProto.nameD (m : google.protobuf.MethodDescriptorProto) : _root_.String :=
  m.name.getD _root_.Inhabited.default

partial def google.protobuf.MethodDescriptorProto.input_typeD (m : google.protobuf.MethodDescriptorProto) : _root_.String :=
  m.input_type.getD _root_.Inhabited.default

partial def google.protobuf.MethodDescriptorProto.output_typeD (m : google.protobuf.MethodDescriptorProto) : _root_.String :=
  m.output_type.getD _root_.Inhabited.default

partial def google.protobuf.MethodDescriptorProto.optionsD (m : google.protobuf.MethodDescriptorProto) : google.protobuf.MethodOptions :=
  m.options.getD _root_.Inhabited.default

partial def google.protobuf.MethodDescriptorProto.client_streamingD (m : google.protobuf.MethodDescriptorProto) : _root_.Bool :=
  m.client_streaming.getD _root_.Inhabited.default

partial def google.protobuf.MethodDescriptorProto.server_streamingD (m : google.protobuf.MethodDescriptorProto) : _root_.Bool :=
  m.server_streaming.getD _root_.Inhabited.default

end

def google.protobuf.MethodDescriptorProto.has_name (m : google.protobuf.MethodDescriptorProto) : _root_.Bool :=
  m.name.isSome

def google.protobuf.MethodDescriptorProto.has_input_type (m : google.protobuf.MethodDescriptorProto) : _root_.Bool :=
  m.input_type.isSome

def google.protobuf.MethodDescriptorProto.has_output_type (m : google.protobuf.MethodDescriptorProto) : _root_.Bool :=
  m.output_type.isSome

def google.protobuf.MethodDescriptorProto.has_options (m : google.protobuf.MethodDescriptorProto) : _root_.Bool :=
  m.options.isSome

def google.protobuf.MethodDescriptorProto.has_client_streaming (m : google.protobuf.MethodDescriptorProto) : _root_.Bool :=
  m.client_streaming.isSome

def google.protobuf.MethodDescriptorProto.has_server_streaming (m : google.protobuf.MethodDescriptorProto) : _root_.Bool :=
  m.server_streaming.isSome

structure google.protobuf.ServiceOptions where
  features : _root_.Option google.protobuf.FeatureSet := _root_.Option.none
  deprecated : _root_.Option _root_.Bool := _root_.Option.none
  uninterpreted_option : _root_.Array google.protobuf.UninterpretedOption := #[]
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.ServiceOptions.«Default.Value» : google.protobuf.ServiceOptions :=
  {
    features := _root_.Option.none
    deprecated := _root_.Option.none
    uninterpreted_option := #[]
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.ServiceOptions.instInhabited? : _root_.Inhabited google.protobuf.ServiceOptions :=
  ⟨google.protobuf.ServiceOptions.«Default.Value»⟩

end

mutual

partial def google.protobuf.ServiceOptions.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.ServiceOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 3
  let msg ← Protobuf.Encoding.Generated.setOption 34 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FeatureSet.toMessageWithOptions options)) val.features) msg
  let msg ← Protobuf.Encoding.Generated.setOption 33 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.deprecated) msg
  let msg ← if val.uninterpreted_option.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 999 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.UninterpretedOption.toMessageWithOptions options)) val.uninterpreted_option) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.ServiceOptions.toMessage : google.protobuf.ServiceOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.ServiceOptions.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.ServiceOptions.builder : google.protobuf.ServiceOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.ServiceOptions.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.ServiceOptions.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.ServiceOptions) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ServiceOptions := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.ServiceOptions × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.ServiceOptions × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 34 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSet.«_pb$decodeInto» options depth recordMsg 34 st.features
        return ({ st with features := value }, seen)) unknown
    else if r.fieldNum == 33 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 33
        return ({ st with deprecated := value? }, seen)) unknown
    else if r.fieldNum == 999 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.UninterpretedOption.decoderRepWithOptions options depth recordMsg 999
        return ({ st with uninterpreted_option := st.uninterpreted_option ++ values }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.ServiceOptions.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ServiceOptions := fun options depth =>
  google.protobuf.ServiceOptions.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.ServiceOptions.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ServiceOptions :=
  google.protobuf.ServiceOptions.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.ServiceOptions.merge : google.protobuf.ServiceOptions → google.protobuf.ServiceOptions → google.protobuf.ServiceOptions := fun a b =>
  {
    features := Protobuf.Encoding.Generated.mergeOption google.protobuf.FeatureSet.merge a.features b.features
    deprecated := b.deprecated <|> a.deprecated
    uninterpreted_option := a.uninterpreted_option ++ b.uninterpreted_option
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.ServiceOptions.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.ServiceOptions) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.ServiceOptions.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.ServiceOptions.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.ServiceOptions) :=
  google.protobuf.ServiceOptions.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.ServiceOptions.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.ServiceOptions) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.ServiceOptions.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.ServiceOptions.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.ServiceOptions) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.ServiceOptions.fromMessage

partial def google.protobuf.ServiceOptions.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.ServiceOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.ServiceOptions.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.ServiceOptions.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.ServiceOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.ServiceOptions.toMessageWithOptions options x))

partial def google.protobuf.ServiceOptions.encode : google.protobuf.ServiceOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.ServiceOptions.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.ServiceOptions.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ServiceOptions := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.ServiceOptions.fromMessageWithOptions options 0 msg

partial def google.protobuf.ServiceOptions.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ServiceOptions :=
  google.protobuf.ServiceOptions.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.ServiceOptions.featuresD (m : google.protobuf.ServiceOptions) : google.protobuf.FeatureSet :=
  m.features.getD _root_.Inhabited.default

partial def google.protobuf.ServiceOptions.deprecatedD (m : google.protobuf.ServiceOptions) : _root_.Bool :=
  m.deprecated.getD _root_.Inhabited.default

end

def google.protobuf.ServiceOptions.has_features (m : google.protobuf.ServiceOptions) : _root_.Bool :=
  m.features.isSome

def google.protobuf.ServiceOptions.has_deprecated (m : google.protobuf.ServiceOptions) : _root_.Bool :=
  m.deprecated.isSome

def google.protobuf.ServiceOptions.has_uninterpreted_option (m : google.protobuf.ServiceOptions) : _root_.Bool :=
  !m.uninterpreted_option.isEmpty

structure google.protobuf.ServiceDescriptorProto where
  name : _root_.Option _root_.String := _root_.Option.none
  method : _root_.Array google.protobuf.MethodDescriptorProto := #[]
  options : _root_.Option google.protobuf.ServiceOptions := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.ServiceDescriptorProto.«Default.Value» : google.protobuf.ServiceDescriptorProto :=
  {
    name := _root_.Option.none
    method := #[]
    options := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.ServiceDescriptorProto.instInhabited? : _root_.Inhabited google.protobuf.ServiceDescriptorProto :=
  ⟨google.protobuf.ServiceDescriptorProto.«Default.Value»⟩

end

mutual

partial def google.protobuf.ServiceDescriptorProto.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.ServiceDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 3
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.name) msg
  let msg ← if val.method.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 2 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.MethodDescriptorProto.toMessageWithOptions options)) val.method) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.ServiceOptions.toMessageWithOptions options)) val.options) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.ServiceDescriptorProto.toMessage : google.protobuf.ServiceDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.ServiceDescriptorProto.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.ServiceDescriptorProto.builder : google.protobuf.ServiceDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.ServiceDescriptorProto.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.ServiceDescriptorProto.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.ServiceDescriptorProto) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ServiceDescriptorProto := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.ServiceDescriptorProto × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.ServiceDescriptorProto × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 1
        return ({ st with name := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.MethodDescriptorProto.decoderRepWithOptions options depth recordMsg 2
        return ({ st with method := st.method ++ values }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.ServiceOptions.«_pb$decodeInto» options depth recordMsg 3 st.options
        return ({ st with options := value }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.ServiceDescriptorProto.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ServiceDescriptorProto := fun options depth =>
  google.protobuf.ServiceDescriptorProto.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.ServiceDescriptorProto.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ServiceDescriptorProto :=
  google.protobuf.ServiceDescriptorProto.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.ServiceDescriptorProto.merge : google.protobuf.ServiceDescriptorProto → google.protobuf.ServiceDescriptorProto → google.protobuf.ServiceDescriptorProto := fun a b =>
  {
    name := b.name <|> a.name
    method := a.method ++ b.method
    options := Protobuf.Encoding.Generated.mergeOption google.protobuf.ServiceOptions.merge a.options b.options
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.ServiceDescriptorProto.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.ServiceDescriptorProto) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.ServiceDescriptorProto.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.ServiceDescriptorProto.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.ServiceDescriptorProto) :=
  google.protobuf.ServiceDescriptorProto.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.ServiceDescriptorProto.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.ServiceDescriptorProto) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.ServiceDescriptorProto.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.ServiceDescriptorProto.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.ServiceDescriptorProto) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.ServiceDescriptorProto.fromMessage

partial def google.protobuf.ServiceDescriptorProto.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.ServiceDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.ServiceDescriptorProto.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.ServiceDescriptorProto.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.ServiceDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.ServiceDescriptorProto.toMessageWithOptions options x))

partial def google.protobuf.ServiceDescriptorProto.encode : google.protobuf.ServiceDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.ServiceDescriptorProto.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.ServiceDescriptorProto.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ServiceDescriptorProto := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.ServiceDescriptorProto.fromMessageWithOptions options 0 msg

partial def google.protobuf.ServiceDescriptorProto.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.ServiceDescriptorProto :=
  google.protobuf.ServiceDescriptorProto.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.ServiceDescriptorProto.nameD (m : google.protobuf.ServiceDescriptorProto) : _root_.String :=
  m.name.getD _root_.Inhabited.default

partial def google.protobuf.ServiceDescriptorProto.optionsD (m : google.protobuf.ServiceDescriptorProto) : google.protobuf.ServiceOptions :=
  m.options.getD _root_.Inhabited.default

end

def google.protobuf.ServiceDescriptorProto.has_name (m : google.protobuf.ServiceDescriptorProto) : _root_.Bool :=
  m.name.isSome

def google.protobuf.ServiceDescriptorProto.has_method (m : google.protobuf.ServiceDescriptorProto) : _root_.Bool :=
  !m.method.isEmpty

def google.protobuf.ServiceDescriptorProto.has_options (m : google.protobuf.ServiceDescriptorProto) : _root_.Bool :=
  m.options.isSome

structure google.protobuf.FileOptions where
  java_package : _root_.Option _root_.String := _root_.Option.none
  java_outer_classname : _root_.Option _root_.String := _root_.Option.none
  java_multiple_files : _root_.Option _root_.Bool := _root_.Option.none
  java_generate_equals_and_hash : _root_.Option _root_.Bool := _root_.Option.none
  java_string_check_utf8 : _root_.Option _root_.Bool := _root_.Option.none
  optimize_for : _root_.Option google.protobuf.FileOptions.OptimizeMode := _root_.Option.none
  go_package : _root_.Option _root_.String := _root_.Option.none
  cc_generic_services : _root_.Option _root_.Bool := _root_.Option.none
  java_generic_services : _root_.Option _root_.Bool := _root_.Option.none
  py_generic_services : _root_.Option _root_.Bool := _root_.Option.none
  deprecated : _root_.Option _root_.Bool := _root_.Option.none
  cc_enable_arenas : _root_.Option _root_.Bool := _root_.Option.none
  objc_class_prefix : _root_.Option _root_.String := _root_.Option.none
  csharp_namespace : _root_.Option _root_.String := _root_.Option.none
  swift_prefix : _root_.Option _root_.String := _root_.Option.none
  php_class_prefix : _root_.Option _root_.String := _root_.Option.none
  php_namespace : _root_.Option _root_.String := _root_.Option.none
  php_metadata_namespace : _root_.Option _root_.String := _root_.Option.none
  ruby_package : _root_.Option _root_.String := _root_.Option.none
  features : _root_.Option google.protobuf.FeatureSet := _root_.Option.none
  uninterpreted_option : _root_.Array google.protobuf.UninterpretedOption := #[]
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.FileOptions.«Default.Value» : google.protobuf.FileOptions :=
  {
    java_package := _root_.Option.none
    java_outer_classname := _root_.Option.none
    java_multiple_files := _root_.Option.none
    java_generate_equals_and_hash := _root_.Option.none
    java_string_check_utf8 := _root_.Option.none
    optimize_for := _root_.Option.none
    go_package := _root_.Option.none
    cc_generic_services := _root_.Option.none
    java_generic_services := _root_.Option.none
    py_generic_services := _root_.Option.none
    deprecated := _root_.Option.none
    cc_enable_arenas := _root_.Option.none
    objc_class_prefix := _root_.Option.none
    csharp_namespace := _root_.Option.none
    swift_prefix := _root_.Option.none
    php_class_prefix := _root_.Option.none
    php_namespace := _root_.Option.none
    php_metadata_namespace := _root_.Option.none
    ruby_package := _root_.Option.none
    features := _root_.Option.none
    uninterpreted_option := #[]
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.FileOptions.instInhabited? : _root_.Inhabited google.protobuf.FileOptions :=
  ⟨google.protobuf.FileOptions.«Default.Value»⟩

end

mutual

partial def google.protobuf.FileOptions.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FileOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 21
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.java_package) msg
  let msg ← Protobuf.Encoding.Generated.setOption 8 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.java_outer_classname) msg
  let msg ← Protobuf.Encoding.Generated.setOption 10 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.java_multiple_files) msg
  let msg ← Protobuf.Encoding.Generated.setOption 20 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.java_generate_equals_and_hash) msg
  let msg ← Protobuf.Encoding.Generated.setOption 27 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.java_string_check_utf8) msg
  let msg ← Protobuf.Encoding.Generated.setOption 9 (_root_.Option.mapM google.protobuf.FileOptions.OptimizeMode.builder val.optimize_for) msg
  let msg ← Protobuf.Encoding.Generated.setOption 11 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.go_package) msg
  let msg ← Protobuf.Encoding.Generated.setOption 16 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.cc_generic_services) msg
  let msg ← Protobuf.Encoding.Generated.setOption 17 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.java_generic_services) msg
  let msg ← Protobuf.Encoding.Generated.setOption 18 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.py_generic_services) msg
  let msg ← Protobuf.Encoding.Generated.setOption 23 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.deprecated) msg
  let msg ← Protobuf.Encoding.Generated.setOption 31 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofBool val.cc_enable_arenas) msg
  let msg ← Protobuf.Encoding.Generated.setOption 36 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.objc_class_prefix) msg
  let msg ← Protobuf.Encoding.Generated.setOption 37 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.csharp_namespace) msg
  let msg ← Protobuf.Encoding.Generated.setOption 39 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.swift_prefix) msg
  let msg ← Protobuf.Encoding.Generated.setOption 40 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.php_class_prefix) msg
  let msg ← Protobuf.Encoding.Generated.setOption 41 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.php_namespace) msg
  let msg ← Protobuf.Encoding.Generated.setOption 44 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.php_metadata_namespace) msg
  let msg ← Protobuf.Encoding.Generated.setOption 45 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.ruby_package) msg
  let msg ← Protobuf.Encoding.Generated.setOption 50 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FeatureSet.toMessageWithOptions options)) val.features) msg
  let msg ← if val.uninterpreted_option.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 999 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.UninterpretedOption.toMessageWithOptions options)) val.uninterpreted_option) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.FileOptions.toMessage : google.protobuf.FileOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.FileOptions.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FileOptions.builder : google.protobuf.FileOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.FileOptions.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.FileOptions.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.FileOptions) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileOptions := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.FileOptions × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.FileOptions × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 1
        return ({ st with java_package := value? }, seen)) unknown
    else if r.fieldNum == 8 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 8
        return ({ st with java_outer_classname := value? }, seen)) unknown
    else if r.fieldNum == 10 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 10
        return ({ st with java_multiple_files := value? }, seen)) unknown
    else if r.fieldNum == 20 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 20
        return ({ st with java_generate_equals_and_hash := value? }, seen)) unknown
    else if r.fieldNum == 27 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 27
        return ({ st with java_string_check_utf8 := value? }, seen)) unknown
    else if r.fieldNum == 9 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.FileOptions.OptimizeMode.decoder? recordMsg 9
        return ({ st with optimize_for := value? }, seen)) unknown
    else if r.fieldNum == 11 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 11
        return ({ st with go_package := value? }, seen)) unknown
    else if r.fieldNum == 16 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 16
        return ({ st with cc_generic_services := value? }, seen)) unknown
    else if r.fieldNum == 17 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 17
        return ({ st with java_generic_services := value? }, seen)) unknown
    else if r.fieldNum == 18 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 18
        return ({ st with py_generic_services := value? }, seen)) unknown
    else if r.fieldNum == 23 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 23
        return ({ st with deprecated := value? }, seen)) unknown
    else if r.fieldNum == 31 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getBool? recordMsg 31
        return ({ st with cc_enable_arenas := value? }, seen)) unknown
    else if r.fieldNum == 36 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 36
        return ({ st with objc_class_prefix := value? }, seen)) unknown
    else if r.fieldNum == 37 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 37
        return ({ st with csharp_namespace := value? }, seen)) unknown
    else if r.fieldNum == 39 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 39
        return ({ st with swift_prefix := value? }, seen)) unknown
    else if r.fieldNum == 40 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 40
        return ({ st with php_class_prefix := value? }, seen)) unknown
    else if r.fieldNum == 41 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 41
        return ({ st with php_namespace := value? }, seen)) unknown
    else if r.fieldNum == 44 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 44
        return ({ st with php_metadata_namespace := value? }, seen)) unknown
    else if r.fieldNum == 45 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 45
        return ({ st with ruby_package := value? }, seen)) unknown
    else if r.fieldNum == 50 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSet.«_pb$decodeInto» options depth recordMsg 50 st.features
        return ({ st with features := value }, seen)) unknown
    else if r.fieldNum == 999 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.UninterpretedOption.decoderRepWithOptions options depth recordMsg 999
        return ({ st with uninterpreted_option := st.uninterpreted_option ++ values }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.FileOptions.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileOptions := fun options depth =>
  google.protobuf.FileOptions.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.FileOptions.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileOptions :=
  google.protobuf.FileOptions.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FileOptions.merge : google.protobuf.FileOptions → google.protobuf.FileOptions → google.protobuf.FileOptions := fun a b =>
  {
    java_package := b.java_package <|> a.java_package
    java_outer_classname := b.java_outer_classname <|> a.java_outer_classname
    java_multiple_files := b.java_multiple_files <|> a.java_multiple_files
    java_generate_equals_and_hash := b.java_generate_equals_and_hash <|> a.java_generate_equals_and_hash
    java_string_check_utf8 := b.java_string_check_utf8 <|> a.java_string_check_utf8
    optimize_for := b.optimize_for <|> a.optimize_for
    go_package := b.go_package <|> a.go_package
    cc_generic_services := b.cc_generic_services <|> a.cc_generic_services
    java_generic_services := b.java_generic_services <|> a.java_generic_services
    py_generic_services := b.py_generic_services <|> a.py_generic_services
    deprecated := b.deprecated <|> a.deprecated
    cc_enable_arenas := b.cc_enable_arenas <|> a.cc_enable_arenas
    objc_class_prefix := b.objc_class_prefix <|> a.objc_class_prefix
    csharp_namespace := b.csharp_namespace <|> a.csharp_namespace
    swift_prefix := b.swift_prefix <|> a.swift_prefix
    php_class_prefix := b.php_class_prefix <|> a.php_class_prefix
    php_namespace := b.php_namespace <|> a.php_namespace
    php_metadata_namespace := b.php_metadata_namespace <|> a.php_metadata_namespace
    ruby_package := b.ruby_package <|> a.ruby_package
    features := Protobuf.Encoding.Generated.mergeOption google.protobuf.FeatureSet.merge a.features b.features
    uninterpreted_option := a.uninterpreted_option ++ b.uninterpreted_option
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.FileOptions.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FileOptions) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FileOptions.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.FileOptions.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FileOptions) :=
  google.protobuf.FileOptions.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FileOptions.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FileOptions) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.FileOptions.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.FileOptions.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FileOptions) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.FileOptions.fromMessage

partial def google.protobuf.FileOptions.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.FileOptions → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.FileOptions.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.FileOptions.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FileOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.FileOptions.toMessageWithOptions options x))

partial def google.protobuf.FileOptions.encode : google.protobuf.FileOptions → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.FileOptions.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FileOptions.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileOptions := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.FileOptions.fromMessageWithOptions options 0 msg

partial def google.protobuf.FileOptions.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileOptions :=
  google.protobuf.FileOptions.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.FileOptions.java_packageD (m : google.protobuf.FileOptions) : _root_.String :=
  m.java_package.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.java_outer_classnameD (m : google.protobuf.FileOptions) : _root_.String :=
  m.java_outer_classname.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.java_multiple_filesD (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.java_multiple_files.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.java_generate_equals_and_hashD (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.java_generate_equals_and_hash.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.java_string_check_utf8D (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.java_string_check_utf8.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.optimize_forD (m : google.protobuf.FileOptions) : google.protobuf.FileOptions.OptimizeMode :=
  m.optimize_for.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.go_packageD (m : google.protobuf.FileOptions) : _root_.String :=
  m.go_package.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.cc_generic_servicesD (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.cc_generic_services.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.java_generic_servicesD (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.java_generic_services.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.py_generic_servicesD (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.py_generic_services.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.deprecatedD (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.deprecated.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.cc_enable_arenasD (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.cc_enable_arenas.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.objc_class_prefixD (m : google.protobuf.FileOptions) : _root_.String :=
  m.objc_class_prefix.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.csharp_namespaceD (m : google.protobuf.FileOptions) : _root_.String :=
  m.csharp_namespace.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.swift_prefixD (m : google.protobuf.FileOptions) : _root_.String :=
  m.swift_prefix.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.php_class_prefixD (m : google.protobuf.FileOptions) : _root_.String :=
  m.php_class_prefix.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.php_namespaceD (m : google.protobuf.FileOptions) : _root_.String :=
  m.php_namespace.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.php_metadata_namespaceD (m : google.protobuf.FileOptions) : _root_.String :=
  m.php_metadata_namespace.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.ruby_packageD (m : google.protobuf.FileOptions) : _root_.String :=
  m.ruby_package.getD _root_.Inhabited.default

partial def google.protobuf.FileOptions.featuresD (m : google.protobuf.FileOptions) : google.protobuf.FeatureSet :=
  m.features.getD _root_.Inhabited.default

end

def google.protobuf.FileOptions.has_java_package (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.java_package.isSome

def google.protobuf.FileOptions.has_java_outer_classname (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.java_outer_classname.isSome

def google.protobuf.FileOptions.has_java_multiple_files (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.java_multiple_files.isSome

def google.protobuf.FileOptions.has_java_generate_equals_and_hash (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.java_generate_equals_and_hash.isSome

def google.protobuf.FileOptions.has_java_string_check_utf8 (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.java_string_check_utf8.isSome

def google.protobuf.FileOptions.has_optimize_for (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.optimize_for.isSome

def google.protobuf.FileOptions.has_go_package (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.go_package.isSome

def google.protobuf.FileOptions.has_cc_generic_services (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.cc_generic_services.isSome

def google.protobuf.FileOptions.has_java_generic_services (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.java_generic_services.isSome

def google.protobuf.FileOptions.has_py_generic_services (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.py_generic_services.isSome

def google.protobuf.FileOptions.has_deprecated (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.deprecated.isSome

def google.protobuf.FileOptions.has_cc_enable_arenas (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.cc_enable_arenas.isSome

def google.protobuf.FileOptions.has_objc_class_prefix (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.objc_class_prefix.isSome

def google.protobuf.FileOptions.has_csharp_namespace (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.csharp_namespace.isSome

def google.protobuf.FileOptions.has_swift_prefix (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.swift_prefix.isSome

def google.protobuf.FileOptions.has_php_class_prefix (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.php_class_prefix.isSome

def google.protobuf.FileOptions.has_php_namespace (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.php_namespace.isSome

def google.protobuf.FileOptions.has_php_metadata_namespace (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.php_metadata_namespace.isSome

def google.protobuf.FileOptions.has_ruby_package (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.ruby_package.isSome

def google.protobuf.FileOptions.has_features (m : google.protobuf.FileOptions) : _root_.Bool :=
  m.features.isSome

def google.protobuf.FileOptions.has_uninterpreted_option (m : google.protobuf.FileOptions) : _root_.Bool :=
  !m.uninterpreted_option.isEmpty

attribute [deprecated "protobuf: deprecated field" (since := "schema")] google.protobuf.FileOptions.java_generate_equals_and_hash

structure google.protobuf.SourceCodeInfo.Location where
  path : _root_.Array _root_.Int32 := #[]
  span : _root_.Array _root_.Int32 := #[]
  leading_comments : _root_.Option _root_.String := _root_.Option.none
  trailing_comments : _root_.Option _root_.String := _root_.Option.none
  leading_detached_comments : _root_.Array _root_.String := #[]
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.SourceCodeInfo.Location.«Default.Value» : google.protobuf.SourceCodeInfo.Location :=
  {
    path := #[]
    span := #[]
    leading_comments := _root_.Option.none
    trailing_comments := _root_.Option.none
    leading_detached_comments := #[]
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.SourceCodeInfo.Location.instInhabited? : _root_.Inhabited google.protobuf.SourceCodeInfo.Location :=
  ⟨google.protobuf.SourceCodeInfo.Location.«Default.Value»⟩

end

mutual

partial def google.protobuf.SourceCodeInfo.Location.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.SourceCodeInfo.Location → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 5
  let msg ← if val.path.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setPacked 1 (_root_.Array.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.path) msg
  let msg ← if val.span.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setPacked 2 (_root_.Array.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.span) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.leading_comments) msg
  let msg ← Protobuf.Encoding.Generated.setOption 4 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.trailing_comments) msg
  let msg ← if val.leading_detached_comments.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 6 (_root_.Array.mapM Protobuf.Encoding.ProtoVal.ofString val.leading_detached_comments) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.SourceCodeInfo.Location.toMessage : google.protobuf.SourceCodeInfo.Location → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.SourceCodeInfo.Location.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.SourceCodeInfo.Location.builder : google.protobuf.SourceCodeInfo.Location → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.SourceCodeInfo.Location.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.SourceCodeInfo.Location.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.SourceCodeInfo.Location) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.SourceCodeInfo.Location := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.SourceCodeInfo.Location × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.SourceCodeInfo.Location × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 recordMsg 1
        return ({ st with path := st.path ++ values }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 recordMsg 2
        return ({ st with span := st.span ++ values }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 3
        return ({ st with leading_comments := value? }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 4
        return ({ st with trailing_comments := value? }, seen)) unknown
    else if r.fieldNum == 6 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← Protobuf.Encoding.Message.getExpandedString recordMsg 6
        return ({ st with leading_detached_comments := st.leading_detached_comments ++ values }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.SourceCodeInfo.Location.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.SourceCodeInfo.Location := fun options depth =>
  google.protobuf.SourceCodeInfo.Location.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.SourceCodeInfo.Location.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.SourceCodeInfo.Location :=
  google.protobuf.SourceCodeInfo.Location.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.SourceCodeInfo.Location.merge : google.protobuf.SourceCodeInfo.Location → google.protobuf.SourceCodeInfo.Location → google.protobuf.SourceCodeInfo.Location := fun a b =>
  {
    path := a.path ++ b.path
    span := a.span ++ b.span
    leading_comments := b.leading_comments <|> a.leading_comments
    trailing_comments := b.trailing_comments <|> a.trailing_comments
    leading_detached_comments := a.leading_detached_comments ++ b.leading_detached_comments
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.SourceCodeInfo.Location.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.SourceCodeInfo.Location) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.SourceCodeInfo.Location.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.SourceCodeInfo.Location.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.SourceCodeInfo.Location) :=
  google.protobuf.SourceCodeInfo.Location.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.SourceCodeInfo.Location.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.SourceCodeInfo.Location) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.SourceCodeInfo.Location.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.SourceCodeInfo.Location.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.SourceCodeInfo.Location) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.SourceCodeInfo.Location.fromMessage

partial def google.protobuf.SourceCodeInfo.Location.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.SourceCodeInfo.Location → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.SourceCodeInfo.Location.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.SourceCodeInfo.Location.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.SourceCodeInfo.Location → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.SourceCodeInfo.Location.toMessageWithOptions options x))

partial def google.protobuf.SourceCodeInfo.Location.encode : google.protobuf.SourceCodeInfo.Location → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.SourceCodeInfo.Location.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.SourceCodeInfo.Location.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.SourceCodeInfo.Location := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.SourceCodeInfo.Location.fromMessageWithOptions options 0 msg

partial def google.protobuf.SourceCodeInfo.Location.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.SourceCodeInfo.Location :=
  google.protobuf.SourceCodeInfo.Location.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.SourceCodeInfo.Location.leading_commentsD (m : google.protobuf.SourceCodeInfo.Location) : _root_.String :=
  m.leading_comments.getD _root_.Inhabited.default

partial def google.protobuf.SourceCodeInfo.Location.trailing_commentsD (m : google.protobuf.SourceCodeInfo.Location) : _root_.String :=
  m.trailing_comments.getD _root_.Inhabited.default

end

def google.protobuf.SourceCodeInfo.Location.has_path (m : google.protobuf.SourceCodeInfo.Location) : _root_.Bool :=
  !m.path.isEmpty

def google.protobuf.SourceCodeInfo.Location.has_span (m : google.protobuf.SourceCodeInfo.Location) : _root_.Bool :=
  !m.span.isEmpty

def google.protobuf.SourceCodeInfo.Location.has_leading_comments (m : google.protobuf.SourceCodeInfo.Location) : _root_.Bool :=
  m.leading_comments.isSome

def google.protobuf.SourceCodeInfo.Location.has_trailing_comments (m : google.protobuf.SourceCodeInfo.Location) : _root_.Bool :=
  m.trailing_comments.isSome

def google.protobuf.SourceCodeInfo.Location.has_leading_detached_comments (m : google.protobuf.SourceCodeInfo.Location) : _root_.Bool :=
  !m.leading_detached_comments.isEmpty

structure google.protobuf.SourceCodeInfo where
  location : _root_.Array google.protobuf.SourceCodeInfo.Location := #[]
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.SourceCodeInfo.«Default.Value» : google.protobuf.SourceCodeInfo :=
  {
    location := #[]
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.SourceCodeInfo.instInhabited? : _root_.Inhabited google.protobuf.SourceCodeInfo :=
  ⟨google.protobuf.SourceCodeInfo.«Default.Value»⟩

end

mutual

partial def google.protobuf.SourceCodeInfo.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.SourceCodeInfo → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 1
  let msg ← if val.location.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 1 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.SourceCodeInfo.Location.toMessageWithOptions options)) val.location) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.SourceCodeInfo.toMessage : google.protobuf.SourceCodeInfo → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.SourceCodeInfo.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.SourceCodeInfo.builder : google.protobuf.SourceCodeInfo → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.SourceCodeInfo.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.SourceCodeInfo.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.SourceCodeInfo) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.SourceCodeInfo := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.SourceCodeInfo × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.SourceCodeInfo × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.SourceCodeInfo.Location.decoderRepWithOptions options depth recordMsg 1
        return ({ st with location := st.location ++ values }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.SourceCodeInfo.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.SourceCodeInfo := fun options depth =>
  google.protobuf.SourceCodeInfo.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.SourceCodeInfo.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.SourceCodeInfo :=
  google.protobuf.SourceCodeInfo.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.SourceCodeInfo.merge : google.protobuf.SourceCodeInfo → google.protobuf.SourceCodeInfo → google.protobuf.SourceCodeInfo := fun a b =>
  {
    location := a.location ++ b.location
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.SourceCodeInfo.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.SourceCodeInfo) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.SourceCodeInfo.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.SourceCodeInfo.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.SourceCodeInfo) :=
  google.protobuf.SourceCodeInfo.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.SourceCodeInfo.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.SourceCodeInfo) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.SourceCodeInfo.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.SourceCodeInfo.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.SourceCodeInfo) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.SourceCodeInfo.fromMessage

partial def google.protobuf.SourceCodeInfo.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.SourceCodeInfo → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let child0 ← _root_.Array.mapM (google.protobuf.SourceCodeInfo.Location.«_pb$directPlanWithOptions» options) val.location
  let unknownPlan ← Protobuf.Encoding.Direct.Plan.ofUnknownFields options val.«Unknown.Fields»
  return {
    size := 0 + (child0.foldl (init := 0) fun total plan => total + Protobuf.Encoding.Direct.messageFieldSize 1 plan) + unknownPlan.size
    put := fun out0 =>
      let (_, out1) := (child0.forM fun plan => Protobuf.Encoding.Direct.putMessageField 1 plan) out0
      unknownPlan.put out1 }

partial def google.protobuf.SourceCodeInfo.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.SourceCodeInfo → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  let plan ← google.protobuf.SourceCodeInfo.«_pb$directPlanWithOptions» options x
  return Protobuf.Encoding.Direct.Plan.run plan

partial def google.protobuf.SourceCodeInfo.encode : google.protobuf.SourceCodeInfo → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.SourceCodeInfo.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.SourceCodeInfo.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.SourceCodeInfo := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.SourceCodeInfo.fromMessageWithOptions options 0 msg

partial def google.protobuf.SourceCodeInfo.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.SourceCodeInfo :=
  google.protobuf.SourceCodeInfo.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

end

def google.protobuf.SourceCodeInfo.has_location (m : google.protobuf.SourceCodeInfo) : _root_.Bool :=
  !m.location.isEmpty

structure google.protobuf.FileDescriptorProto where
  name : _root_.Option _root_.String := _root_.Option.none
  package : _root_.Option _root_.String := _root_.Option.none
  dependency : _root_.Array _root_.String := #[]
  public_dependency : _root_.Array _root_.Int32 := #[]
  weak_dependency : _root_.Array _root_.Int32 := #[]
  option_dependency : _root_.Array _root_.String := #[]
  message_type : _root_.Array google.protobuf.DescriptorProto := #[]
  enum_type : _root_.Array google.protobuf.EnumDescriptorProto := #[]
  service : _root_.Array google.protobuf.ServiceDescriptorProto := #[]
  extension : _root_.Array google.protobuf.FieldDescriptorProto := #[]
  options : _root_.Option google.protobuf.FileOptions := _root_.Option.none
  source_code_info : _root_.Option google.protobuf.SourceCodeInfo := _root_.Option.none
  «syntax» : _root_.Option _root_.String := _root_.Option.none
  edition : _root_.Option google.protobuf.Edition := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.FileDescriptorProto.«Default.Value» : google.protobuf.FileDescriptorProto :=
  {
    name := _root_.Option.none
    package := _root_.Option.none
    dependency := #[]
    public_dependency := #[]
    weak_dependency := #[]
    option_dependency := #[]
    message_type := #[]
    enum_type := #[]
    service := #[]
    extension := #[]
    options := _root_.Option.none
    source_code_info := _root_.Option.none
    «syntax» := _root_.Option.none
    edition := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.FileDescriptorProto.instInhabited? : _root_.Inhabited google.protobuf.FileDescriptorProto :=
  ⟨google.protobuf.FileDescriptorProto.«Default.Value»⟩

end

mutual

partial def google.protobuf.FileDescriptorProto.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FileDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 14
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.name) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.package) msg
  let msg ← if val.dependency.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 3 (_root_.Array.mapM Protobuf.Encoding.ProtoVal.ofString val.dependency) msg
  let msg ← if val.public_dependency.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 10 (_root_.Array.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.public_dependency) msg
  let msg ← if val.weak_dependency.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 11 (_root_.Array.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.weak_dependency) msg
  let msg ← if val.option_dependency.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 15 (_root_.Array.mapM Protobuf.Encoding.ProtoVal.ofString val.option_dependency) msg
  let msg ← if val.message_type.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 4 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.DescriptorProto.toMessageWithOptions options)) val.message_type) msg
  let msg ← if val.enum_type.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 5 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.EnumDescriptorProto.toMessageWithOptions options)) val.enum_type) msg
  let msg ← if val.service.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 6 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.ServiceDescriptorProto.toMessageWithOptions options)) val.service) msg
  let msg ← if val.extension.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 7 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FieldDescriptorProto.toMessageWithOptions options)) val.extension) msg
  let msg ← Protobuf.Encoding.Generated.setOption 8 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FileOptions.toMessageWithOptions options)) val.options) msg
  let msg ← Protobuf.Encoding.Generated.setOption 9 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.SourceCodeInfo.toMessageWithOptions options)) val.source_code_info) msg
  let msg ← Protobuf.Encoding.Generated.setOption 12 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.«syntax») msg
  let msg ← Protobuf.Encoding.Generated.setOption 14 (_root_.Option.mapM google.protobuf.Edition.builder val.edition) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.FileDescriptorProto.toMessage : google.protobuf.FileDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.FileDescriptorProto.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FileDescriptorProto.builder : google.protobuf.FileDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.FileDescriptorProto.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.FileDescriptorProto.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.FileDescriptorProto) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileDescriptorProto := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.FileDescriptorProto × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.FileDescriptorProto × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 1
        return ({ st with name := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 2
        return ({ st with package := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← Protobuf.Encoding.Message.getExpandedString recordMsg 3
        return ({ st with dependency := st.dependency ++ values }, seen)) unknown
    else if r.fieldNum == 10 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 recordMsg 10
        return ({ st with public_dependency := st.public_dependency ++ values }, seen)) unknown
    else if r.fieldNum == 11 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 recordMsg 11
        return ({ st with weak_dependency := st.weak_dependency ++ values }, seen)) unknown
    else if r.fieldNum == 15 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← Protobuf.Encoding.Message.getExpandedString recordMsg 15
        return ({ st with option_dependency := st.option_dependency ++ values }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.DescriptorProto.decoderRepWithOptions options depth recordMsg 4
        return ({ st with message_type := st.message_type ++ values }, seen)) unknown
    else if r.fieldNum == 5 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.EnumDescriptorProto.decoderRepWithOptions options depth recordMsg 5
        return ({ st with enum_type := st.enum_type ++ values }, seen)) unknown
    else if r.fieldNum == 6 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.ServiceDescriptorProto.decoderRepWithOptions options depth recordMsg 6
        return ({ st with service := st.service ++ values }, seen)) unknown
    else if r.fieldNum == 7 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.FieldDescriptorProto.decoderRepWithOptions options depth recordMsg 7
        return ({ st with extension := st.extension ++ values }, seen)) unknown
    else if r.fieldNum == 8 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FileOptions.«_pb$decodeInto» options depth recordMsg 8 st.options
        return ({ st with options := value }, seen)) unknown
    else if r.fieldNum == 9 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.SourceCodeInfo.«_pb$decodeInto» options depth recordMsg 9 st.source_code_info
        return ({ st with source_code_info := value }, seen)) unknown
    else if r.fieldNum == 12 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 12
        return ({ st with «syntax» := value? }, seen)) unknown
    else if r.fieldNum == 14 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.Edition.decoder? recordMsg 14
        return ({ st with edition := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.FileDescriptorProto.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileDescriptorProto := fun options depth =>
  google.protobuf.FileDescriptorProto.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.FileDescriptorProto.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileDescriptorProto :=
  google.protobuf.FileDescriptorProto.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FileDescriptorProto.merge : google.protobuf.FileDescriptorProto → google.protobuf.FileDescriptorProto → google.protobuf.FileDescriptorProto := fun a b =>
  {
    name := b.name <|> a.name
    package := b.package <|> a.package
    dependency := a.dependency ++ b.dependency
    public_dependency := a.public_dependency ++ b.public_dependency
    weak_dependency := a.weak_dependency ++ b.weak_dependency
    option_dependency := a.option_dependency ++ b.option_dependency
    message_type := a.message_type ++ b.message_type
    enum_type := a.enum_type ++ b.enum_type
    service := a.service ++ b.service
    extension := a.extension ++ b.extension
    options := Protobuf.Encoding.Generated.mergeOption google.protobuf.FileOptions.merge a.options b.options
    source_code_info := Protobuf.Encoding.Generated.mergeOption google.protobuf.SourceCodeInfo.merge a.source_code_info b.source_code_info
    «syntax» := b.«syntax» <|> a.«syntax»
    edition := b.edition <|> a.edition
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.FileDescriptorProto.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FileDescriptorProto) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FileDescriptorProto.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.FileDescriptorProto.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FileDescriptorProto) :=
  google.protobuf.FileDescriptorProto.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FileDescriptorProto.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FileDescriptorProto) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.FileDescriptorProto.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.FileDescriptorProto.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FileDescriptorProto) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.FileDescriptorProto.fromMessage

partial def google.protobuf.FileDescriptorProto.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.FileDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.FileDescriptorProto.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.FileDescriptorProto.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FileDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.FileDescriptorProto.toMessageWithOptions options x))

partial def google.protobuf.FileDescriptorProto.encode : google.protobuf.FileDescriptorProto → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.FileDescriptorProto.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FileDescriptorProto.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileDescriptorProto := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.FileDescriptorProto.fromMessageWithOptions options 0 msg

partial def google.protobuf.FileDescriptorProto.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileDescriptorProto :=
  google.protobuf.FileDescriptorProto.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.FileDescriptorProto.nameD (m : google.protobuf.FileDescriptorProto) : _root_.String :=
  m.name.getD _root_.Inhabited.default

partial def google.protobuf.FileDescriptorProto.packageD (m : google.protobuf.FileDescriptorProto) : _root_.String :=
  m.package.getD _root_.Inhabited.default

partial def google.protobuf.FileDescriptorProto.optionsD (m : google.protobuf.FileDescriptorProto) : google.protobuf.FileOptions :=
  m.options.getD _root_.Inhabited.default

partial def google.protobuf.FileDescriptorProto.source_code_infoD (m : google.protobuf.FileDescriptorProto) : google.protobuf.SourceCodeInfo :=
  m.source_code_info.getD _root_.Inhabited.default

partial def google.protobuf.FileDescriptorProto.syntaxD (m : google.protobuf.FileDescriptorProto) : _root_.String :=
  m.«syntax».getD _root_.Inhabited.default

partial def google.protobuf.FileDescriptorProto.editionD (m : google.protobuf.FileDescriptorProto) : google.protobuf.Edition :=
  m.edition.getD _root_.Inhabited.default

end

def google.protobuf.FileDescriptorProto.has_name (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  m.name.isSome

def google.protobuf.FileDescriptorProto.has_package (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  m.package.isSome

def google.protobuf.FileDescriptorProto.has_dependency (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  !m.dependency.isEmpty

def google.protobuf.FileDescriptorProto.has_public_dependency (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  !m.public_dependency.isEmpty

def google.protobuf.FileDescriptorProto.has_weak_dependency (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  !m.weak_dependency.isEmpty

def google.protobuf.FileDescriptorProto.has_option_dependency (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  !m.option_dependency.isEmpty

def google.protobuf.FileDescriptorProto.has_message_type (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  !m.message_type.isEmpty

def google.protobuf.FileDescriptorProto.has_enum_type (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  !m.enum_type.isEmpty

def google.protobuf.FileDescriptorProto.has_service (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  !m.service.isEmpty

def google.protobuf.FileDescriptorProto.has_extension (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  !m.extension.isEmpty

def google.protobuf.FileDescriptorProto.has_options (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  m.options.isSome

def google.protobuf.FileDescriptorProto.has_source_code_info (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  m.source_code_info.isSome

def google.protobuf.FileDescriptorProto.has_syntax (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  m.«syntax».isSome

def google.protobuf.FileDescriptorProto.has_edition (m : google.protobuf.FileDescriptorProto) : _root_.Bool :=
  m.edition.isSome

structure google.protobuf.FileDescriptorSet where
  file : _root_.Array google.protobuf.FileDescriptorProto := #[]
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.FileDescriptorSet.«Default.Value» : google.protobuf.FileDescriptorSet :=
  {
    file := #[]
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.FileDescriptorSet.instInhabited? : _root_.Inhabited google.protobuf.FileDescriptorSet :=
  ⟨google.protobuf.FileDescriptorSet.«Default.Value»⟩

end

mutual

partial def google.protobuf.FileDescriptorSet.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FileDescriptorSet → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 1
  let msg ← if val.file.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 1 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FileDescriptorProto.toMessageWithOptions options)) val.file) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.FileDescriptorSet.toMessage : google.protobuf.FileDescriptorSet → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.FileDescriptorSet.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FileDescriptorSet.builder : google.protobuf.FileDescriptorSet → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.FileDescriptorSet.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.FileDescriptorSet.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.FileDescriptorSet) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileDescriptorSet := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.FileDescriptorSet × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.FileDescriptorSet × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.FileDescriptorProto.decoderRepWithOptions options depth recordMsg 1
        return ({ st with file := st.file ++ values }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.FileDescriptorSet.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileDescriptorSet := fun options depth =>
  google.protobuf.FileDescriptorSet.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.FileDescriptorSet.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileDescriptorSet :=
  google.protobuf.FileDescriptorSet.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FileDescriptorSet.merge : google.protobuf.FileDescriptorSet → google.protobuf.FileDescriptorSet → google.protobuf.FileDescriptorSet := fun a b =>
  {
    file := a.file ++ b.file
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.FileDescriptorSet.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FileDescriptorSet) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FileDescriptorSet.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.FileDescriptorSet.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FileDescriptorSet) :=
  google.protobuf.FileDescriptorSet.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FileDescriptorSet.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FileDescriptorSet) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.FileDescriptorSet.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.FileDescriptorSet.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FileDescriptorSet) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.FileDescriptorSet.fromMessage

partial def google.protobuf.FileDescriptorSet.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.FileDescriptorSet → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let child0 ← _root_.Array.mapM (google.protobuf.FileDescriptorProto.«_pb$directPlanWithOptions» options) val.file
  let unknownPlan ← Protobuf.Encoding.Direct.Plan.ofUnknownFields options val.«Unknown.Fields»
  return {
    size := 0 + (child0.foldl (init := 0) fun total plan => total + Protobuf.Encoding.Direct.messageFieldSize 1 plan) + unknownPlan.size
    put := fun out0 =>
      let (_, out1) := (child0.forM fun plan => Protobuf.Encoding.Direct.putMessageField 1 plan) out0
      unknownPlan.put out1 }

partial def google.protobuf.FileDescriptorSet.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FileDescriptorSet → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  let plan ← google.protobuf.FileDescriptorSet.«_pb$directPlanWithOptions» options x
  return Protobuf.Encoding.Direct.Plan.run plan

partial def google.protobuf.FileDescriptorSet.encode : google.protobuf.FileDescriptorSet → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.FileDescriptorSet.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FileDescriptorSet.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileDescriptorSet := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.FileDescriptorSet.fromMessageWithOptions options 0 msg

partial def google.protobuf.FileDescriptorSet.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FileDescriptorSet :=
  google.protobuf.FileDescriptorSet.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

end

def google.protobuf.FileDescriptorSet.has_file (m : google.protobuf.FileDescriptorSet) : _root_.Bool :=
  !m.file.isEmpty

structure google.protobuf.FeatureSet.VisibilityFeature where
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.FeatureSet.VisibilityFeature.«Default.Value» : google.protobuf.FeatureSet.VisibilityFeature :=
  {
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.FeatureSet.VisibilityFeature.instInhabited? : _root_.Inhabited google.protobuf.FeatureSet.VisibilityFeature :=
  ⟨google.protobuf.FeatureSet.VisibilityFeature.«Default.Value»⟩

end

mutual

partial def google.protobuf.FeatureSet.VisibilityFeature.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FeatureSet.VisibilityFeature → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 0
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.FeatureSet.VisibilityFeature.toMessage : google.protobuf.FeatureSet.VisibilityFeature → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.FeatureSet.VisibilityFeature.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FeatureSet.VisibilityFeature.builder : google.protobuf.FeatureSet.VisibilityFeature → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.FeatureSet.VisibilityFeature.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.FeatureSet.VisibilityFeature.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.FeatureSet.VisibilityFeature) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSet.VisibilityFeature := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.FeatureSet.VisibilityFeature × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.FeatureSet.VisibilityFeature × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.FeatureSet.VisibilityFeature.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSet.VisibilityFeature := fun options depth =>
  google.protobuf.FeatureSet.VisibilityFeature.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.FeatureSet.VisibilityFeature.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSet.VisibilityFeature :=
  google.protobuf.FeatureSet.VisibilityFeature.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FeatureSet.VisibilityFeature.merge : google.protobuf.FeatureSet.VisibilityFeature → google.protobuf.FeatureSet.VisibilityFeature → google.protobuf.FeatureSet.VisibilityFeature := fun a b =>
  {
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.FeatureSet.VisibilityFeature.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSet.VisibilityFeature) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSet.VisibilityFeature.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.FeatureSet.VisibilityFeature.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSet.VisibilityFeature) :=
  google.protobuf.FeatureSet.VisibilityFeature.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FeatureSet.VisibilityFeature.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.VisibilityFeature) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.FeatureSet.VisibilityFeature.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.FeatureSet.VisibilityFeature.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSet.VisibilityFeature) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.FeatureSet.VisibilityFeature.fromMessage

partial def google.protobuf.FeatureSet.VisibilityFeature.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.FeatureSet.VisibilityFeature → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let unknownPlan ← Protobuf.Encoding.Direct.Plan.ofUnknownFields options val.«Unknown.Fields»
  return {
    size := 0 + unknownPlan.size
    put := fun out0 =>
      unknownPlan.put out0 }

partial def google.protobuf.FeatureSet.VisibilityFeature.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FeatureSet.VisibilityFeature → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  let plan ← google.protobuf.FeatureSet.VisibilityFeature.«_pb$directPlanWithOptions» options x
  return Protobuf.Encoding.Direct.Plan.run plan

partial def google.protobuf.FeatureSet.VisibilityFeature.encode : google.protobuf.FeatureSet.VisibilityFeature → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.FeatureSet.VisibilityFeature.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FeatureSet.VisibilityFeature.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSet.VisibilityFeature := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.FeatureSet.VisibilityFeature.fromMessageWithOptions options 0 msg

partial def google.protobuf.FeatureSet.VisibilityFeature.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSet.VisibilityFeature :=
  google.protobuf.FeatureSet.VisibilityFeature.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

end

structure google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault where
  edition : _root_.Option google.protobuf.Edition := _root_.Option.none
  overridable_features : _root_.Option google.protobuf.FeatureSet := _root_.Option.none
  fixed_features : _root_.Option google.protobuf.FeatureSet := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.«Default.Value» : google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault :=
  {
    edition := _root_.Option.none
    overridable_features := _root_.Option.none
    fixed_features := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.instInhabited? : _root_.Inhabited google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault :=
  ⟨google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.«Default.Value»⟩

end

mutual

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 3
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM google.protobuf.Edition.builder val.edition) msg
  let msg ← Protobuf.Encoding.Generated.setOption 4 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FeatureSet.toMessageWithOptions options)) val.overridable_features) msg
  let msg ← Protobuf.Encoding.Generated.setOption 5 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FeatureSet.toMessageWithOptions options)) val.fixed_features) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.toMessage : google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.builder : google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.Edition.decoder? recordMsg 3
        return ({ st with edition := value? }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSet.«_pb$decodeInto» options depth recordMsg 4 st.overridable_features
        return ({ st with overridable_features := value }, seen)) unknown
    else if r.fieldNum == 5 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSet.«_pb$decodeInto» options depth recordMsg 5 st.fixed_features
        return ({ st with fixed_features := value }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault := fun options depth =>
  google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault :=
  google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.merge : google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault → google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault → google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault := fun a b =>
  {
    edition := b.edition <|> a.edition
    overridable_features := Protobuf.Encoding.Generated.mergeOption google.protobuf.FeatureSet.merge a.overridable_features b.overridable_features
    fixed_features := Protobuf.Encoding.Generated.mergeOption google.protobuf.FeatureSet.merge a.fixed_features b.fixed_features
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault) :=
  google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.fromMessage

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.toMessageWithOptions options x))

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.encode : google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.fromMessageWithOptions options 0 msg

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault :=
  google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.editionD (m : google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault) : google.protobuf.Edition :=
  m.edition.getD _root_.Inhabited.default

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.overridable_featuresD (m : google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault) : google.protobuf.FeatureSet :=
  m.overridable_features.getD _root_.Inhabited.default

partial def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.fixed_featuresD (m : google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault) : google.protobuf.FeatureSet :=
  m.fixed_features.getD _root_.Inhabited.default

end

def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.has_edition (m : google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault) : _root_.Bool :=
  m.edition.isSome

def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.has_overridable_features (m : google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault) : _root_.Bool :=
  m.overridable_features.isSome

def google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.has_fixed_features (m : google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault) : _root_.Bool :=
  m.fixed_features.isSome

structure google.protobuf.FeatureSetDefaults where
  defaults : _root_.Array google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault := #[]
  minimum_edition : _root_.Option google.protobuf.Edition := _root_.Option.none
  maximum_edition : _root_.Option google.protobuf.Edition := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.FeatureSetDefaults.«Default.Value» : google.protobuf.FeatureSetDefaults :=
  {
    defaults := #[]
    minimum_edition := _root_.Option.none
    maximum_edition := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.FeatureSetDefaults.instInhabited? : _root_.Inhabited google.protobuf.FeatureSetDefaults :=
  ⟨google.protobuf.FeatureSetDefaults.«Default.Value»⟩

end

mutual

partial def google.protobuf.FeatureSetDefaults.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FeatureSetDefaults → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 3
  let msg ← if val.defaults.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 1 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.toMessageWithOptions options)) val.defaults) msg
  let msg ← Protobuf.Encoding.Generated.setOption 4 (_root_.Option.mapM google.protobuf.Edition.builder val.minimum_edition) msg
  let msg ← Protobuf.Encoding.Generated.setOption 5 (_root_.Option.mapM google.protobuf.Edition.builder val.maximum_edition) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.FeatureSetDefaults.toMessage : google.protobuf.FeatureSetDefaults → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.FeatureSetDefaults.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FeatureSetDefaults.builder : google.protobuf.FeatureSetDefaults → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.FeatureSetDefaults.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.FeatureSetDefaults.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.FeatureSetDefaults) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSetDefaults := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.FeatureSetDefaults × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.FeatureSetDefaults × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.FeatureSetDefaults.FeatureSetEditionDefault.decoderRepWithOptions options depth recordMsg 1
        return ({ st with defaults := st.defaults ++ values }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.Edition.decoder? recordMsg 4
        return ({ st with minimum_edition := value? }, seen)) unknown
    else if r.fieldNum == 5 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.Edition.decoder? recordMsg 5
        return ({ st with maximum_edition := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.FeatureSetDefaults.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSetDefaults := fun options depth =>
  google.protobuf.FeatureSetDefaults.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.FeatureSetDefaults.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSetDefaults :=
  google.protobuf.FeatureSetDefaults.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FeatureSetDefaults.merge : google.protobuf.FeatureSetDefaults → google.protobuf.FeatureSetDefaults → google.protobuf.FeatureSetDefaults := fun a b =>
  {
    defaults := a.defaults ++ b.defaults
    minimum_edition := b.minimum_edition <|> a.minimum_edition
    maximum_edition := b.maximum_edition <|> a.maximum_edition
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.FeatureSetDefaults.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSetDefaults) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.FeatureSetDefaults.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.FeatureSetDefaults.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.FeatureSetDefaults) :=
  google.protobuf.FeatureSetDefaults.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.FeatureSetDefaults.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSetDefaults) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.FeatureSetDefaults.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.FeatureSetDefaults.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.FeatureSetDefaults) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.FeatureSetDefaults.fromMessage

partial def google.protobuf.FeatureSetDefaults.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.FeatureSetDefaults → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.FeatureSetDefaults.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.FeatureSetDefaults.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.FeatureSetDefaults → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.FeatureSetDefaults.toMessageWithOptions options x))

partial def google.protobuf.FeatureSetDefaults.encode : google.protobuf.FeatureSetDefaults → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.FeatureSetDefaults.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.FeatureSetDefaults.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSetDefaults := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.FeatureSetDefaults.fromMessageWithOptions options 0 msg

partial def google.protobuf.FeatureSetDefaults.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.FeatureSetDefaults :=
  google.protobuf.FeatureSetDefaults.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.FeatureSetDefaults.minimum_editionD (m : google.protobuf.FeatureSetDefaults) : google.protobuf.Edition :=
  m.minimum_edition.getD _root_.Inhabited.default

partial def google.protobuf.FeatureSetDefaults.maximum_editionD (m : google.protobuf.FeatureSetDefaults) : google.protobuf.Edition :=
  m.maximum_edition.getD _root_.Inhabited.default

end

def google.protobuf.FeatureSetDefaults.has_defaults (m : google.protobuf.FeatureSetDefaults) : _root_.Bool :=
  !m.defaults.isEmpty

def google.protobuf.FeatureSetDefaults.has_minimum_edition (m : google.protobuf.FeatureSetDefaults) : _root_.Bool :=
  m.minimum_edition.isSome

def google.protobuf.FeatureSetDefaults.has_maximum_edition (m : google.protobuf.FeatureSetDefaults) : _root_.Bool :=
  m.maximum_edition.isSome

structure google.protobuf.GeneratedCodeInfo.Annotation where
  path : _root_.Array _root_.Int32 := #[]
  source_file : _root_.Option _root_.String := _root_.Option.none
  begin : _root_.Option _root_.Int32 := _root_.Option.none
  «end» : _root_.Option _root_.Int32 := _root_.Option.none
  semantic : _root_.Option google.protobuf.GeneratedCodeInfo.Annotation.Semantic := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.GeneratedCodeInfo.Annotation.«Default.Value» : google.protobuf.GeneratedCodeInfo.Annotation :=
  {
    path := #[]
    source_file := _root_.Option.none
    begin := _root_.Option.none
    «end» := _root_.Option.none
    semantic := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.GeneratedCodeInfo.Annotation.instInhabited? : _root_.Inhabited google.protobuf.GeneratedCodeInfo.Annotation :=
  ⟨google.protobuf.GeneratedCodeInfo.Annotation.«Default.Value»⟩

end

mutual

partial def google.protobuf.GeneratedCodeInfo.Annotation.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.GeneratedCodeInfo.Annotation → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 5
  let msg ← if val.path.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setPacked 1 (_root_.Array.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.path) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.source_file) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.begin) msg
  let msg ← Protobuf.Encoding.Generated.setOption 4 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.«end») msg
  let msg ← Protobuf.Encoding.Generated.setOption 5 (_root_.Option.mapM google.protobuf.GeneratedCodeInfo.Annotation.Semantic.builder val.semantic) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.GeneratedCodeInfo.Annotation.toMessage : google.protobuf.GeneratedCodeInfo.Annotation → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.GeneratedCodeInfo.Annotation.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.GeneratedCodeInfo.Annotation.builder : google.protobuf.GeneratedCodeInfo.Annotation → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.GeneratedCodeInfo.Annotation.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.GeneratedCodeInfo.Annotation.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.GeneratedCodeInfo.Annotation) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.GeneratedCodeInfo.Annotation := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.GeneratedCodeInfo.Annotation × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.GeneratedCodeInfo.Annotation × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 recordMsg 1
        return ({ st with path := st.path ++ values }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 2
        return ({ st with source_file := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 3
        return ({ st with begin := value? }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 4
        return ({ st with «end» := value? }, seen)) unknown
    else if r.fieldNum == 5 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← google.protobuf.GeneratedCodeInfo.Annotation.Semantic.decoder? recordMsg 5
        return ({ st with semantic := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.GeneratedCodeInfo.Annotation.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.GeneratedCodeInfo.Annotation := fun options depth =>
  google.protobuf.GeneratedCodeInfo.Annotation.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.GeneratedCodeInfo.Annotation.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.GeneratedCodeInfo.Annotation :=
  google.protobuf.GeneratedCodeInfo.Annotation.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.GeneratedCodeInfo.Annotation.merge : google.protobuf.GeneratedCodeInfo.Annotation → google.protobuf.GeneratedCodeInfo.Annotation → google.protobuf.GeneratedCodeInfo.Annotation := fun a b =>
  {
    path := a.path ++ b.path
    source_file := b.source_file <|> a.source_file
    begin := b.begin <|> a.begin
    «end» := b.«end» <|> a.«end»
    semantic := b.semantic <|> a.semantic
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.GeneratedCodeInfo.Annotation.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.GeneratedCodeInfo.Annotation) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.GeneratedCodeInfo.Annotation.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.GeneratedCodeInfo.Annotation.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.GeneratedCodeInfo.Annotation) :=
  google.protobuf.GeneratedCodeInfo.Annotation.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.GeneratedCodeInfo.Annotation.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.GeneratedCodeInfo.Annotation) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.GeneratedCodeInfo.Annotation.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.GeneratedCodeInfo.Annotation.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.GeneratedCodeInfo.Annotation) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.GeneratedCodeInfo.Annotation.fromMessage

partial def google.protobuf.GeneratedCodeInfo.Annotation.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.GeneratedCodeInfo.Annotation → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.GeneratedCodeInfo.Annotation.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.GeneratedCodeInfo.Annotation.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.GeneratedCodeInfo.Annotation → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.GeneratedCodeInfo.Annotation.toMessageWithOptions options x))

partial def google.protobuf.GeneratedCodeInfo.Annotation.encode : google.protobuf.GeneratedCodeInfo.Annotation → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.GeneratedCodeInfo.Annotation.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.GeneratedCodeInfo.Annotation.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.GeneratedCodeInfo.Annotation := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.GeneratedCodeInfo.Annotation.fromMessageWithOptions options 0 msg

partial def google.protobuf.GeneratedCodeInfo.Annotation.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.GeneratedCodeInfo.Annotation :=
  google.protobuf.GeneratedCodeInfo.Annotation.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.GeneratedCodeInfo.Annotation.source_fileD (m : google.protobuf.GeneratedCodeInfo.Annotation) : _root_.String :=
  m.source_file.getD _root_.Inhabited.default

partial def google.protobuf.GeneratedCodeInfo.Annotation.beginD (m : google.protobuf.GeneratedCodeInfo.Annotation) : _root_.Int32 :=
  m.begin.getD _root_.Inhabited.default

partial def google.protobuf.GeneratedCodeInfo.Annotation.endD (m : google.protobuf.GeneratedCodeInfo.Annotation) : _root_.Int32 :=
  m.«end».getD _root_.Inhabited.default

partial def google.protobuf.GeneratedCodeInfo.Annotation.semanticD (m : google.protobuf.GeneratedCodeInfo.Annotation) : google.protobuf.GeneratedCodeInfo.Annotation.Semantic :=
  m.semantic.getD _root_.Inhabited.default

end

def google.protobuf.GeneratedCodeInfo.Annotation.has_path (m : google.protobuf.GeneratedCodeInfo.Annotation) : _root_.Bool :=
  !m.path.isEmpty

def google.protobuf.GeneratedCodeInfo.Annotation.has_source_file (m : google.protobuf.GeneratedCodeInfo.Annotation) : _root_.Bool :=
  m.source_file.isSome

def google.protobuf.GeneratedCodeInfo.Annotation.has_begin (m : google.protobuf.GeneratedCodeInfo.Annotation) : _root_.Bool :=
  m.begin.isSome

def google.protobuf.GeneratedCodeInfo.Annotation.has_end (m : google.protobuf.GeneratedCodeInfo.Annotation) : _root_.Bool :=
  m.«end».isSome

def google.protobuf.GeneratedCodeInfo.Annotation.has_semantic (m : google.protobuf.GeneratedCodeInfo.Annotation) : _root_.Bool :=
  m.semantic.isSome

structure google.protobuf.GeneratedCodeInfo where
  annotation : _root_.Array google.protobuf.GeneratedCodeInfo.Annotation := #[]
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.GeneratedCodeInfo.«Default.Value» : google.protobuf.GeneratedCodeInfo :=
  {
    annotation := #[]
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.GeneratedCodeInfo.instInhabited? : _root_.Inhabited google.protobuf.GeneratedCodeInfo :=
  ⟨google.protobuf.GeneratedCodeInfo.«Default.Value»⟩

end

mutual

partial def google.protobuf.GeneratedCodeInfo.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.GeneratedCodeInfo → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 1
  let msg ← if val.annotation.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 1 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.GeneratedCodeInfo.Annotation.toMessageWithOptions options)) val.annotation) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.GeneratedCodeInfo.toMessage : google.protobuf.GeneratedCodeInfo → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.GeneratedCodeInfo.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.GeneratedCodeInfo.builder : google.protobuf.GeneratedCodeInfo → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.GeneratedCodeInfo.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.GeneratedCodeInfo.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.GeneratedCodeInfo) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.GeneratedCodeInfo := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.GeneratedCodeInfo × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.GeneratedCodeInfo × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.GeneratedCodeInfo.Annotation.decoderRepWithOptions options depth recordMsg 1
        return ({ st with annotation := st.annotation ++ values }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.GeneratedCodeInfo.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.GeneratedCodeInfo := fun options depth =>
  google.protobuf.GeneratedCodeInfo.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.GeneratedCodeInfo.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.GeneratedCodeInfo :=
  google.protobuf.GeneratedCodeInfo.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.GeneratedCodeInfo.merge : google.protobuf.GeneratedCodeInfo → google.protobuf.GeneratedCodeInfo → google.protobuf.GeneratedCodeInfo := fun a b =>
  {
    annotation := a.annotation ++ b.annotation
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.GeneratedCodeInfo.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.GeneratedCodeInfo) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.GeneratedCodeInfo.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.GeneratedCodeInfo.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.GeneratedCodeInfo) :=
  google.protobuf.GeneratedCodeInfo.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.GeneratedCodeInfo.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.GeneratedCodeInfo) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.GeneratedCodeInfo.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.GeneratedCodeInfo.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.GeneratedCodeInfo) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.GeneratedCodeInfo.fromMessage

partial def google.protobuf.GeneratedCodeInfo.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.GeneratedCodeInfo → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let child0 ← _root_.Array.mapM (google.protobuf.GeneratedCodeInfo.Annotation.«_pb$directPlanWithOptions» options) val.annotation
  let unknownPlan ← Protobuf.Encoding.Direct.Plan.ofUnknownFields options val.«Unknown.Fields»
  return {
    size := 0 + (child0.foldl (init := 0) fun total plan => total + Protobuf.Encoding.Direct.messageFieldSize 1 plan) + unknownPlan.size
    put := fun out0 =>
      let (_, out1) := (child0.forM fun plan => Protobuf.Encoding.Direct.putMessageField 1 plan) out0
      unknownPlan.put out1 }

partial def google.protobuf.GeneratedCodeInfo.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.GeneratedCodeInfo → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  let plan ← google.protobuf.GeneratedCodeInfo.«_pb$directPlanWithOptions» options x
  return Protobuf.Encoding.Direct.Plan.run plan

partial def google.protobuf.GeneratedCodeInfo.encode : google.protobuf.GeneratedCodeInfo → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.GeneratedCodeInfo.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.GeneratedCodeInfo.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.GeneratedCodeInfo := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.GeneratedCodeInfo.fromMessageWithOptions options 0 msg

partial def google.protobuf.GeneratedCodeInfo.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.GeneratedCodeInfo :=
  google.protobuf.GeneratedCodeInfo.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

end

def google.protobuf.GeneratedCodeInfo.has_annotation (m : google.protobuf.GeneratedCodeInfo) : _root_.Bool :=
  !m.annotation.isEmpty
