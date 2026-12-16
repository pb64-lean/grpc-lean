module

public import Protobuf.Encoding
public import Protobuf.Google.descriptor

public section

set_option maxRecDepth 16384
set_option maxHeartbeats 0
set_option linter.unusedVariables false

inductive google.protobuf.compiler.CodeGeneratorResponse.Feature where
  | FEATURE_NONE
  | FEATURE_PROTO3_OPTIONAL
  | FEATURE_SUPPORTS_EDITIONS
  | «Unknown.Value» (raw : _root_.Int32)
  deriving _root_.BEq

mutual

partial def google.protobuf.compiler.CodeGeneratorResponse.Feature.«Default.Value» : google.protobuf.compiler.CodeGeneratorResponse.Feature :=
  google.protobuf.compiler.CodeGeneratorResponse.Feature.FEATURE_NONE

end

mutual

instance google.protobuf.compiler.CodeGeneratorResponse.Feature.instInhabited? : _root_.Inhabited google.protobuf.compiler.CodeGeneratorResponse.Feature :=
  ⟨google.protobuf.compiler.CodeGeneratorResponse.Feature.FEATURE_NONE⟩

end

mutual

partial def google.protobuf.compiler.CodeGeneratorResponse.Feature.toInt32 : google.protobuf.compiler.CodeGeneratorResponse.Feature → _root_.Int32
  | google.protobuf.compiler.CodeGeneratorResponse.Feature.FEATURE_NONE => 0
  | google.protobuf.compiler.CodeGeneratorResponse.Feature.FEATURE_PROTO3_OPTIONAL => 1
  | google.protobuf.compiler.CodeGeneratorResponse.Feature.FEATURE_SUPPORTS_EDITIONS => 2
  | google.protobuf.compiler.CodeGeneratorResponse.Feature.«Unknown.Value» raw => raw

partial def google.protobuf.compiler.CodeGeneratorResponse.Feature.fromInt32 : _root_.Int32 → google.protobuf.compiler.CodeGeneratorResponse.Feature
  | 0 => google.protobuf.compiler.CodeGeneratorResponse.Feature.FEATURE_NONE
  | 1 => google.protobuf.compiler.CodeGeneratorResponse.Feature.FEATURE_PROTO3_OPTIONAL
  | 2 => google.protobuf.compiler.CodeGeneratorResponse.Feature.FEATURE_SUPPORTS_EDITIONS
  | raw => google.protobuf.compiler.CodeGeneratorResponse.Feature.«Unknown.Value» raw

partial def google.protobuf.compiler.CodeGeneratorResponse.Feature.isKnown : google.protobuf.compiler.CodeGeneratorResponse.Feature → _root_.Bool
  | google.protobuf.compiler.CodeGeneratorResponse.Feature.«Unknown.Value» _ => _root_.Bool.false
  | _ => _root_.Bool.true

partial def google.protobuf.compiler.CodeGeneratorResponse.Feature.builder : google.protobuf.compiler.CodeGeneratorResponse.Feature → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val =>
  Protobuf.Encoding.ProtoVal.ofVarint_int32 (google.protobuf.compiler.CodeGeneratorResponse.Feature.toInt32 val)

partial def google.protobuf.compiler.CodeGeneratorResponse.Feature.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.compiler.CodeGeneratorResponse.Feature) := fun msg fieldNum => do
  let value? ← Protobuf.Encoding.Message.getVarint_int32? msg fieldNum
  return value?.map google.protobuf.compiler.CodeGeneratorResponse.Feature.fromInt32

partial def google.protobuf.compiler.CodeGeneratorResponse.Feature.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.compiler.CodeGeneratorResponse.Feature) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getRepeatedVarint_int32 msg fieldNum
  return values.map google.protobuf.compiler.CodeGeneratorResponse.Feature.fromInt32

partial def google.protobuf.compiler.CodeGeneratorResponse.Feature.decoder_rep_packed : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.compiler.CodeGeneratorResponse.Feature) := fun msg fieldNum => do
  let values ← Protobuf.Encoding.Message.getPackedVarint_int32 msg fieldNum
  return values.map google.protobuf.compiler.CodeGeneratorResponse.Feature.fromInt32

end

structure google.protobuf.compiler.Version where
  major : _root_.Option _root_.Int32 := _root_.Option.none
  minor : _root_.Option _root_.Int32 := _root_.Option.none
  patch : _root_.Option _root_.Int32 := _root_.Option.none
  suffix : _root_.Option _root_.String := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.compiler.Version.«Default.Value» : google.protobuf.compiler.Version :=
  {
    major := _root_.Option.none
    minor := _root_.Option.none
    patch := _root_.Option.none
    suffix := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.compiler.Version.instInhabited? : _root_.Inhabited google.protobuf.compiler.Version :=
  ⟨google.protobuf.compiler.Version.«Default.Value»⟩

end

mutual

partial def google.protobuf.compiler.Version.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.compiler.Version → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 4
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.major) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.minor) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.patch) msg
  let msg ← Protobuf.Encoding.Generated.setOption 4 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.suffix) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.compiler.Version.toMessage : google.protobuf.compiler.Version → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.compiler.Version.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.compiler.Version.builder : google.protobuf.compiler.Version → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.compiler.Version.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.compiler.Version.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.compiler.Version) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.Version := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.compiler.Version × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.compiler.Version × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 1
        return ({ st with major := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 2
        return ({ st with minor := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 3
        return ({ st with patch := value? }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 4
        return ({ st with suffix := value? }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.compiler.Version.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.Version := fun options depth =>
  google.protobuf.compiler.Version.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.compiler.Version.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.Version :=
  google.protobuf.compiler.Version.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.compiler.Version.merge : google.protobuf.compiler.Version → google.protobuf.compiler.Version → google.protobuf.compiler.Version := fun a b =>
  {
    major := b.major <|> a.major
    minor := b.minor <|> a.minor
    patch := b.patch <|> a.patch
    suffix := b.suffix <|> a.suffix
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.compiler.Version.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.compiler.Version) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.compiler.Version.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.compiler.Version.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.compiler.Version) :=
  google.protobuf.compiler.Version.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.compiler.Version.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.compiler.Version) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.compiler.Version.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.compiler.Version.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.compiler.Version) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.compiler.Version.fromMessage

partial def google.protobuf.compiler.Version.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.compiler.Version → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.compiler.Version.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.compiler.Version.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.compiler.Version → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.compiler.Version.toMessageWithOptions options x))

partial def google.protobuf.compiler.Version.encode : google.protobuf.compiler.Version → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.compiler.Version.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.compiler.Version.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.Version := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.compiler.Version.fromMessageWithOptions options 0 msg

partial def google.protobuf.compiler.Version.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.Version :=
  google.protobuf.compiler.Version.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.compiler.Version.majorD (m : google.protobuf.compiler.Version) : _root_.Int32 :=
  m.major.getD _root_.Inhabited.default

partial def google.protobuf.compiler.Version.minorD (m : google.protobuf.compiler.Version) : _root_.Int32 :=
  m.minor.getD _root_.Inhabited.default

partial def google.protobuf.compiler.Version.patchD (m : google.protobuf.compiler.Version) : _root_.Int32 :=
  m.patch.getD _root_.Inhabited.default

partial def google.protobuf.compiler.Version.suffixD (m : google.protobuf.compiler.Version) : _root_.String :=
  m.suffix.getD _root_.Inhabited.default

end

def google.protobuf.compiler.Version.has_major (m : google.protobuf.compiler.Version) : _root_.Bool :=
  m.major.isSome

def google.protobuf.compiler.Version.has_minor (m : google.protobuf.compiler.Version) : _root_.Bool :=
  m.minor.isSome

def google.protobuf.compiler.Version.has_patch (m : google.protobuf.compiler.Version) : _root_.Bool :=
  m.patch.isSome

def google.protobuf.compiler.Version.has_suffix (m : google.protobuf.compiler.Version) : _root_.Bool :=
  m.suffix.isSome

structure google.protobuf.compiler.CodeGeneratorRequest where
  file_to_generate : _root_.Array _root_.String := #[]
  parameter : _root_.Option _root_.String := _root_.Option.none
  proto_file : _root_.Array google.protobuf.FileDescriptorProto := #[]
  source_file_descriptors : _root_.Array google.protobuf.FileDescriptorProto := #[]
  compiler_version : _root_.Option google.protobuf.compiler.Version := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.compiler.CodeGeneratorRequest.«Default.Value» : google.protobuf.compiler.CodeGeneratorRequest :=
  {
    file_to_generate := #[]
    parameter := _root_.Option.none
    proto_file := #[]
    source_file_descriptors := #[]
    compiler_version := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.compiler.CodeGeneratorRequest.instInhabited? : _root_.Inhabited google.protobuf.compiler.CodeGeneratorRequest :=
  ⟨google.protobuf.compiler.CodeGeneratorRequest.«Default.Value»⟩

end

mutual

partial def google.protobuf.compiler.CodeGeneratorRequest.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.compiler.CodeGeneratorRequest → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 5
  let msg ← if val.file_to_generate.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 1 (_root_.Array.mapM Protobuf.Encoding.ProtoVal.ofString val.file_to_generate) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.parameter) msg
  let msg ← if val.proto_file.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 15 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FileDescriptorProto.toMessageWithOptions options)) val.proto_file) msg
  let msg ← if val.source_file_descriptors.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 17 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.FileDescriptorProto.toMessageWithOptions options)) val.source_file_descriptors) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.compiler.Version.toMessageWithOptions options)) val.compiler_version) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.compiler.CodeGeneratorRequest.toMessage : google.protobuf.compiler.CodeGeneratorRequest → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.compiler.CodeGeneratorRequest.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.compiler.CodeGeneratorRequest.builder : google.protobuf.compiler.CodeGeneratorRequest → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.compiler.CodeGeneratorRequest.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.compiler.CodeGeneratorRequest.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.compiler.CodeGeneratorRequest) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorRequest := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.compiler.CodeGeneratorRequest × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.compiler.CodeGeneratorRequest × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← Protobuf.Encoding.Message.getExpandedString recordMsg 1
        return ({ st with file_to_generate := st.file_to_generate ++ values }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 2
        return ({ st with parameter := value? }, seen)) unknown
    else if r.fieldNum == 15 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.FileDescriptorProto.decoderRepWithOptions options depth recordMsg 15
        return ({ st with proto_file := st.proto_file ++ values }, seen)) unknown
    else if r.fieldNum == 17 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.FileDescriptorProto.decoderRepWithOptions options depth recordMsg 17
        return ({ st with source_file_descriptors := st.source_file_descriptors ++ values }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.compiler.Version.«_pb$decodeInto» options depth recordMsg 3 st.compiler_version
        return ({ st with compiler_version := value }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.compiler.CodeGeneratorRequest.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorRequest := fun options depth =>
  google.protobuf.compiler.CodeGeneratorRequest.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.compiler.CodeGeneratorRequest.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorRequest :=
  google.protobuf.compiler.CodeGeneratorRequest.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.compiler.CodeGeneratorRequest.merge : google.protobuf.compiler.CodeGeneratorRequest → google.protobuf.compiler.CodeGeneratorRequest → google.protobuf.compiler.CodeGeneratorRequest := fun a b =>
  {
    file_to_generate := a.file_to_generate ++ b.file_to_generate
    parameter := b.parameter <|> a.parameter
    proto_file := a.proto_file ++ b.proto_file
    source_file_descriptors := a.source_file_descriptors ++ b.source_file_descriptors
    compiler_version := Protobuf.Encoding.Generated.mergeOption google.protobuf.compiler.Version.merge a.compiler_version b.compiler_version
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.compiler.CodeGeneratorRequest.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.compiler.CodeGeneratorRequest) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.compiler.CodeGeneratorRequest.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.compiler.CodeGeneratorRequest.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.compiler.CodeGeneratorRequest) :=
  google.protobuf.compiler.CodeGeneratorRequest.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.compiler.CodeGeneratorRequest.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.compiler.CodeGeneratorRequest) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.compiler.CodeGeneratorRequest.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.compiler.CodeGeneratorRequest.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.compiler.CodeGeneratorRequest) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.compiler.CodeGeneratorRequest.fromMessage

partial def google.protobuf.compiler.CodeGeneratorRequest.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.compiler.CodeGeneratorRequest → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.compiler.CodeGeneratorRequest.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.compiler.CodeGeneratorRequest.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.compiler.CodeGeneratorRequest → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.compiler.CodeGeneratorRequest.toMessageWithOptions options x))

partial def google.protobuf.compiler.CodeGeneratorRequest.encode : google.protobuf.compiler.CodeGeneratorRequest → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.compiler.CodeGeneratorRequest.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.compiler.CodeGeneratorRequest.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorRequest := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.compiler.CodeGeneratorRequest.fromMessageWithOptions options 0 msg

partial def google.protobuf.compiler.CodeGeneratorRequest.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorRequest :=
  google.protobuf.compiler.CodeGeneratorRequest.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.compiler.CodeGeneratorRequest.parameterD (m : google.protobuf.compiler.CodeGeneratorRequest) : _root_.String :=
  m.parameter.getD _root_.Inhabited.default

partial def google.protobuf.compiler.CodeGeneratorRequest.compiler_versionD (m : google.protobuf.compiler.CodeGeneratorRequest) : google.protobuf.compiler.Version :=
  m.compiler_version.getD _root_.Inhabited.default

end

def google.protobuf.compiler.CodeGeneratorRequest.has_file_to_generate (m : google.protobuf.compiler.CodeGeneratorRequest) : _root_.Bool :=
  !m.file_to_generate.isEmpty

def google.protobuf.compiler.CodeGeneratorRequest.has_parameter (m : google.protobuf.compiler.CodeGeneratorRequest) : _root_.Bool :=
  m.parameter.isSome

def google.protobuf.compiler.CodeGeneratorRequest.has_proto_file (m : google.protobuf.compiler.CodeGeneratorRequest) : _root_.Bool :=
  !m.proto_file.isEmpty

def google.protobuf.compiler.CodeGeneratorRequest.has_source_file_descriptors (m : google.protobuf.compiler.CodeGeneratorRequest) : _root_.Bool :=
  !m.source_file_descriptors.isEmpty

def google.protobuf.compiler.CodeGeneratorRequest.has_compiler_version (m : google.protobuf.compiler.CodeGeneratorRequest) : _root_.Bool :=
  m.compiler_version.isSome

structure google.protobuf.compiler.CodeGeneratorResponse.File where
  name : _root_.Option _root_.String := _root_.Option.none
  insertion_point : _root_.Option _root_.String := _root_.Option.none
  content : _root_.Option _root_.String := _root_.Option.none
  generated_code_info : _root_.Option google.protobuf.GeneratedCodeInfo := _root_.Option.none
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.compiler.CodeGeneratorResponse.File.«Default.Value» : google.protobuf.compiler.CodeGeneratorResponse.File :=
  {
    name := _root_.Option.none
    insertion_point := _root_.Option.none
    content := _root_.Option.none
    generated_code_info := _root_.Option.none
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.compiler.CodeGeneratorResponse.File.instInhabited? : _root_.Inhabited google.protobuf.compiler.CodeGeneratorResponse.File :=
  ⟨google.protobuf.compiler.CodeGeneratorResponse.File.«Default.Value»⟩

end

mutual

partial def google.protobuf.compiler.CodeGeneratorResponse.File.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.compiler.CodeGeneratorResponse.File → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 4
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.name) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.insertion_point) msg
  let msg ← Protobuf.Encoding.Generated.setOption 15 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.content) msg
  let msg ← Protobuf.Encoding.Generated.setOption 16 (_root_.Option.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.GeneratedCodeInfo.toMessageWithOptions options)) val.generated_code_info) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.compiler.CodeGeneratorResponse.File.toMessage : google.protobuf.compiler.CodeGeneratorResponse.File → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.compiler.CodeGeneratorResponse.File.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.compiler.CodeGeneratorResponse.File.builder : google.protobuf.compiler.CodeGeneratorResponse.File → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.compiler.CodeGeneratorResponse.File.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.compiler.CodeGeneratorResponse.File.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.compiler.CodeGeneratorResponse.File) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorResponse.File := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.compiler.CodeGeneratorResponse.File × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.compiler.CodeGeneratorResponse.File × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 1
        return ({ st with name := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 2
        return ({ st with insertion_point := value? }, seen)) unknown
    else if r.fieldNum == 15 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 15
        return ({ st with content := value? }, seen)) unknown
    else if r.fieldNum == 16 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value ← Protobuf.Encoding.Generated.decodeMessageField google.protobuf.GeneratedCodeInfo.«_pb$decodeInto» options depth recordMsg 16 st.generated_code_info
        return ({ st with generated_code_info := value }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.compiler.CodeGeneratorResponse.File.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorResponse.File := fun options depth =>
  google.protobuf.compiler.CodeGeneratorResponse.File.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.compiler.CodeGeneratorResponse.File.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorResponse.File :=
  google.protobuf.compiler.CodeGeneratorResponse.File.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.compiler.CodeGeneratorResponse.File.merge : google.protobuf.compiler.CodeGeneratorResponse.File → google.protobuf.compiler.CodeGeneratorResponse.File → google.protobuf.compiler.CodeGeneratorResponse.File := fun a b =>
  {
    name := b.name <|> a.name
    insertion_point := b.insertion_point <|> a.insertion_point
    content := b.content <|> a.content
    generated_code_info := Protobuf.Encoding.Generated.mergeOption google.protobuf.GeneratedCodeInfo.merge a.generated_code_info b.generated_code_info
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.compiler.CodeGeneratorResponse.File.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.compiler.CodeGeneratorResponse.File) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.compiler.CodeGeneratorResponse.File.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.compiler.CodeGeneratorResponse.File.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.compiler.CodeGeneratorResponse.File) :=
  google.protobuf.compiler.CodeGeneratorResponse.File.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.compiler.CodeGeneratorResponse.File.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.compiler.CodeGeneratorResponse.File) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.compiler.CodeGeneratorResponse.File.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.compiler.CodeGeneratorResponse.File.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.compiler.CodeGeneratorResponse.File) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.compiler.CodeGeneratorResponse.File.fromMessage

partial def google.protobuf.compiler.CodeGeneratorResponse.File.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.compiler.CodeGeneratorResponse.File → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.compiler.CodeGeneratorResponse.File.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.compiler.CodeGeneratorResponse.File.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.compiler.CodeGeneratorResponse.File → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.compiler.CodeGeneratorResponse.File.toMessageWithOptions options x))

partial def google.protobuf.compiler.CodeGeneratorResponse.File.encode : google.protobuf.compiler.CodeGeneratorResponse.File → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.compiler.CodeGeneratorResponse.File.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.compiler.CodeGeneratorResponse.File.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorResponse.File := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.compiler.CodeGeneratorResponse.File.fromMessageWithOptions options 0 msg

partial def google.protobuf.compiler.CodeGeneratorResponse.File.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorResponse.File :=
  google.protobuf.compiler.CodeGeneratorResponse.File.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.compiler.CodeGeneratorResponse.File.nameD (m : google.protobuf.compiler.CodeGeneratorResponse.File) : _root_.String :=
  m.name.getD _root_.Inhabited.default

partial def google.protobuf.compiler.CodeGeneratorResponse.File.insertion_pointD (m : google.protobuf.compiler.CodeGeneratorResponse.File) : _root_.String :=
  m.insertion_point.getD _root_.Inhabited.default

partial def google.protobuf.compiler.CodeGeneratorResponse.File.contentD (m : google.protobuf.compiler.CodeGeneratorResponse.File) : _root_.String :=
  m.content.getD _root_.Inhabited.default

partial def google.protobuf.compiler.CodeGeneratorResponse.File.generated_code_infoD (m : google.protobuf.compiler.CodeGeneratorResponse.File) : google.protobuf.GeneratedCodeInfo :=
  m.generated_code_info.getD _root_.Inhabited.default

end

def google.protobuf.compiler.CodeGeneratorResponse.File.has_name (m : google.protobuf.compiler.CodeGeneratorResponse.File) : _root_.Bool :=
  m.name.isSome

def google.protobuf.compiler.CodeGeneratorResponse.File.has_insertion_point (m : google.protobuf.compiler.CodeGeneratorResponse.File) : _root_.Bool :=
  m.insertion_point.isSome

def google.protobuf.compiler.CodeGeneratorResponse.File.has_content (m : google.protobuf.compiler.CodeGeneratorResponse.File) : _root_.Bool :=
  m.content.isSome

def google.protobuf.compiler.CodeGeneratorResponse.File.has_generated_code_info (m : google.protobuf.compiler.CodeGeneratorResponse.File) : _root_.Bool :=
  m.generated_code_info.isSome

structure google.protobuf.compiler.CodeGeneratorResponse where
  error : _root_.Option _root_.String := _root_.Option.none
  supported_features : _root_.Option _root_.UInt64 := _root_.Option.none
  minimum_edition : _root_.Option _root_.Int32 := _root_.Option.none
  maximum_edition : _root_.Option _root_.Int32 := _root_.Option.none
  file : _root_.Array google.protobuf.compiler.CodeGeneratorResponse.File := #[]
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.compiler.CodeGeneratorResponse.«Default.Value» : google.protobuf.compiler.CodeGeneratorResponse :=
  {
    error := _root_.Option.none
    supported_features := _root_.Option.none
    minimum_edition := _root_.Option.none
    maximum_edition := _root_.Option.none
    file := #[]
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.compiler.CodeGeneratorResponse.instInhabited? : _root_.Inhabited google.protobuf.compiler.CodeGeneratorResponse :=
  ⟨google.protobuf.compiler.CodeGeneratorResponse.«Default.Value»⟩

end

mutual

partial def google.protobuf.compiler.CodeGeneratorResponse.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.compiler.CodeGeneratorResponse → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 5
  let msg ← Protobuf.Encoding.Generated.setOption 1 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofString val.error) msg
  let msg ← Protobuf.Encoding.Generated.setOption 2 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_uint64 val.supported_features) msg
  let msg ← Protobuf.Encoding.Generated.setOption 3 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.minimum_edition) msg
  let msg ← Protobuf.Encoding.Generated.setOption 4 (_root_.Option.mapM Protobuf.Encoding.ProtoVal.ofVarint_int32 val.maximum_edition) msg
  let msg ← if val.file.isEmpty then _root_.Pure.pure msg else Protobuf.Encoding.Generated.setRepeated 15 (_root_.Array.mapM (Protobuf.Encoding.Generated.messageValue (google.protobuf.compiler.CodeGeneratorResponse.File.toMessageWithOptions options)) val.file) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.compiler.CodeGeneratorResponse.toMessage : google.protobuf.compiler.CodeGeneratorResponse → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.compiler.CodeGeneratorResponse.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.compiler.CodeGeneratorResponse.builder : google.protobuf.compiler.CodeGeneratorResponse → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.compiler.CodeGeneratorResponse.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.compiler.CodeGeneratorResponse.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.compiler.CodeGeneratorResponse) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorResponse := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.compiler.CodeGeneratorResponse × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.compiler.CodeGeneratorResponse × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getString? recordMsg 1
        return ({ st with error := value? }, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_uint64? recordMsg 2
        return ({ st with supported_features := value? }, seen)) unknown
    else if r.fieldNum == 3 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 3
        return ({ st with minimum_edition := value? }, seen)) unknown
    else if r.fieldNum == 4 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 4
        return ({ st with maximum_edition := value? }, seen)) unknown
    else if r.fieldNum == 15 then
      Protobuf.Encoding.Generated.orUnknown (do
        let values ← google.protobuf.compiler.CodeGeneratorResponse.File.decoderRepWithOptions options depth recordMsg 15
        return ({ st with file := st.file ++ values }, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.compiler.CodeGeneratorResponse.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorResponse := fun options depth =>
  google.protobuf.compiler.CodeGeneratorResponse.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.compiler.CodeGeneratorResponse.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorResponse :=
  google.protobuf.compiler.CodeGeneratorResponse.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.compiler.CodeGeneratorResponse.merge : google.protobuf.compiler.CodeGeneratorResponse → google.protobuf.compiler.CodeGeneratorResponse → google.protobuf.compiler.CodeGeneratorResponse := fun a b =>
  {
    error := b.error <|> a.error
    supported_features := b.supported_features <|> a.supported_features
    minimum_edition := b.minimum_edition <|> a.minimum_edition
    maximum_edition := b.maximum_edition <|> a.maximum_edition
    file := a.file ++ b.file
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.compiler.CodeGeneratorResponse.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.compiler.CodeGeneratorResponse) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.compiler.CodeGeneratorResponse.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.compiler.CodeGeneratorResponse.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.compiler.CodeGeneratorResponse) :=
  google.protobuf.compiler.CodeGeneratorResponse.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.compiler.CodeGeneratorResponse.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.compiler.CodeGeneratorResponse) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.compiler.CodeGeneratorResponse.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.compiler.CodeGeneratorResponse.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.compiler.CodeGeneratorResponse) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.compiler.CodeGeneratorResponse.fromMessage

partial def google.protobuf.compiler.CodeGeneratorResponse.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.compiler.CodeGeneratorResponse → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.compiler.CodeGeneratorResponse.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.compiler.CodeGeneratorResponse.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.compiler.CodeGeneratorResponse → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.compiler.CodeGeneratorResponse.toMessageWithOptions options x))

partial def google.protobuf.compiler.CodeGeneratorResponse.encode : google.protobuf.compiler.CodeGeneratorResponse → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.compiler.CodeGeneratorResponse.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.compiler.CodeGeneratorResponse.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorResponse := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.compiler.CodeGeneratorResponse.fromMessageWithOptions options 0 msg

partial def google.protobuf.compiler.CodeGeneratorResponse.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.compiler.CodeGeneratorResponse :=
  google.protobuf.compiler.CodeGeneratorResponse.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

partial def google.protobuf.compiler.CodeGeneratorResponse.errorD (m : google.protobuf.compiler.CodeGeneratorResponse) : _root_.String :=
  m.error.getD _root_.Inhabited.default

partial def google.protobuf.compiler.CodeGeneratorResponse.supported_featuresD (m : google.protobuf.compiler.CodeGeneratorResponse) : _root_.UInt64 :=
  m.supported_features.getD _root_.Inhabited.default

partial def google.protobuf.compiler.CodeGeneratorResponse.minimum_editionD (m : google.protobuf.compiler.CodeGeneratorResponse) : _root_.Int32 :=
  m.minimum_edition.getD _root_.Inhabited.default

partial def google.protobuf.compiler.CodeGeneratorResponse.maximum_editionD (m : google.protobuf.compiler.CodeGeneratorResponse) : _root_.Int32 :=
  m.maximum_edition.getD _root_.Inhabited.default

end

def google.protobuf.compiler.CodeGeneratorResponse.has_error (m : google.protobuf.compiler.CodeGeneratorResponse) : _root_.Bool :=
  m.error.isSome

def google.protobuf.compiler.CodeGeneratorResponse.has_supported_features (m : google.protobuf.compiler.CodeGeneratorResponse) : _root_.Bool :=
  m.supported_features.isSome

def google.protobuf.compiler.CodeGeneratorResponse.has_minimum_edition (m : google.protobuf.compiler.CodeGeneratorResponse) : _root_.Bool :=
  m.minimum_edition.isSome

def google.protobuf.compiler.CodeGeneratorResponse.has_maximum_edition (m : google.protobuf.compiler.CodeGeneratorResponse) : _root_.Bool :=
  m.maximum_edition.isSome

def google.protobuf.compiler.CodeGeneratorResponse.has_file (m : google.protobuf.compiler.CodeGeneratorResponse) : _root_.Bool :=
  !m.file.isEmpty
