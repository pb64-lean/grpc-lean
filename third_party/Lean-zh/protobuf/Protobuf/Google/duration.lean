module

public import Protobuf.Encoding

public section

set_option maxRecDepth 16384
set_option maxHeartbeats 0
set_option linter.unusedVariables false

structure google.protobuf.Duration where
  seconds : _root_.Int64 := 0
  nanos : _root_.Int32 := 0
  «Unknown.Fields» : _root_.Std.HashMap _root_.Nat (_root_.Array Protobuf.Encoding.ProtoVal) := {}

mutual

partial def google.protobuf.Duration.«Default.Value» : google.protobuf.Duration :=
  {
    seconds := _root_.Inhabited.default
    nanos := _root_.Inhabited.default
    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }

end

mutual

instance google.protobuf.Duration.instInhabited? : _root_.Inhabited google.protobuf.Duration :=
  ⟨google.protobuf.Duration.«Default.Value»⟩

end

mutual

partial def google.protobuf.Duration.toMessageWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.Duration → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message := fun options val => do
  let msg := Protobuf.Encoding.Message.emptyWithCapacity 2
  let msg ← if (val.seconds == 0) then _root_.Pure.pure msg else Protobuf.Encoding.Generated.set 1 (Protobuf.Encoding.ProtoVal.ofVarint_int64 val.seconds) msg
  let msg ← if (val.nanos == 0) then _root_.Pure.pure msg else Protobuf.Encoding.Generated.set 2 (Protobuf.Encoding.ProtoVal.ofVarint_int32 val.nanos) msg
  let msg := Protobuf.Encoding.Message.wire_mapWithOptions options msg val.«Unknown.Fields»
  Protobuf.Encoding.Message.validate msg
  return msg

partial def google.protobuf.Duration.toMessage : google.protobuf.Duration → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Message :=
  google.protobuf.Duration.toMessageWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.Duration.builder : google.protobuf.Duration → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.ProtoVal := fun val => do
  let m ← google.protobuf.Duration.toMessage val
  Protobuf.Encoding.ProtoVal.ofMessage m

partial def google.protobuf.Duration.«_pb$decodeInto» : Protobuf.Encoding.DecodeOptions → _root_.Nat → (_root_.Option google.protobuf.Duration) → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.Duration := fun options depth previous msg => do
  let acc ← msg.records.foldlM (init := ((previous.getD _root_.Inhabited.default, _root_.Array.replicate 0 previous.isSome) : (google.protobuf.Duration × _root_.Array _root_.Bool))) fun acc r => do
    let st := acc.1
    let seen := acc.2
    let recordMsg := Protobuf.Encoding.Message.mk #[r]
    let unknown : _root_.Unit → (google.protobuf.Duration × _root_.Array _root_.Bool) := fun _ =>
      ({ st with «Unknown.Fields» := Protobuf.Encoding.Generated.keepUnknown st.«Unknown.Fields» r }, seen)
    if r.fieldNum == 1 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int64? recordMsg 1
        match value? with
        | _root_.Option.some value => return ({ st with seconds := value }, seen)
        | _root_.Option.none => return (st, seen)) unknown
    else if r.fieldNum == 2 then
      Protobuf.Encoding.Generated.orUnknown (do
        let value? ← Protobuf.Encoding.Message.getVarint_int32? recordMsg 2
        match value? with
        | _root_.Option.some value => return ({ st with nanos := value }, seen)
        | _root_.Option.none => return (st, seen)) unknown
    else
      _root_.Pure.pure (unknown ())
  let st := acc.1
  let seen := acc.2
  return st

partial def google.protobuf.Duration.fromMessageWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.Duration := fun options depth =>
  google.protobuf.Duration.«_pb$decodeInto» options depth _root_.Option.none

partial def google.protobuf.Duration.fromMessage : Protobuf.Encoding.Message → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.Duration :=
  google.protobuf.Duration.fromMessageWithOptions Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.Duration.merge : google.protobuf.Duration → google.protobuf.Duration → google.protobuf.Duration := fun a b =>
  {
    seconds := if (b.seconds == 0) then a.seconds else b.seconds
    nanos := if (b.nanos == 0) then a.nanos else b.nanos
    «Unknown.Fields» := Protobuf.Encoding.merge_map a.«Unknown.Fields» b.«Unknown.Fields» }

partial def google.protobuf.Duration.decoderWithOptions? : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.Duration) := fun options depth msg fieldNum =>
  Protobuf.Encoding.Generated.decodeMessageField google.protobuf.Duration.«_pb$decodeInto» options depth msg fieldNum _root_.Option.none

partial def google.protobuf.Duration.decoder? : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Option google.protobuf.Duration) :=
  google.protobuf.Duration.decoderWithOptions? Protobuf.Encoding.DecodeOptions.default 0

partial def google.protobuf.Duration.decoderRepWithOptions : Protobuf.Encoding.DecodeOptions → _root_.Nat → Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.Duration) := fun options depth msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum
  parts.mapM (google.protobuf.Duration.fromMessageWithOptions options (depth + 1))

partial def google.protobuf.Duration.decoder_rep : Protobuf.Encoding.Message → _root_.Nat → _root_.Except Protobuf.Encoding.ProtoError (_root_.Array google.protobuf.Duration) := fun msg fieldNum => do
  let parts ← Protobuf.Encoding.Message.getExpandedMessage msg fieldNum
  parts.mapM google.protobuf.Duration.fromMessage

partial def google.protobuf.Duration.«_pb$directPlanWithOptions» : Protobuf.Encoding.EncodeOptions → google.protobuf.Duration → _root_.Except Protobuf.Encoding.ProtoError Protobuf.Encoding.Direct.Plan := fun options val => do
  let msg ← google.protobuf.Duration.toMessageWithOptions options val
  Protobuf.Encoding.Direct.Plan.ofMessage msg

partial def google.protobuf.Duration.encodeWithOptions : Protobuf.Encoding.EncodeOptions → google.protobuf.Duration → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray := fun options x => do
  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← google.protobuf.Duration.toMessageWithOptions options x))

partial def google.protobuf.Duration.encode : google.protobuf.Duration → _root_.Except Protobuf.Encoding.ProtoError _root_.ByteArray :=
  google.protobuf.Duration.encodeWithOptions Protobuf.Encoding.EncodeOptions.default

partial def google.protobuf.Duration.decodeWithOptions : Protobuf.Encoding.DecodeOptions → _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.Duration := fun options bytes => do
  options.checkMessageSize bytes.size
  let parsed := (_root_.Binary.Get.run (Protobuf.Encoding.getMessageWithOptions options 0) bytes).toExcept
  let msg ← Protobuf.Encoding.protoDecodeParseResultExcept parsed
  google.protobuf.Duration.fromMessageWithOptions options 0 msg

partial def google.protobuf.Duration.decode : _root_.ByteArray → _root_.Except Protobuf.Encoding.ProtoError google.protobuf.Duration :=
  google.protobuf.Duration.decodeWithOptions Protobuf.Encoding.DecodeOptions.default

end

def google.protobuf.Duration.has_seconds (m : google.protobuf.Duration) : _root_.Bool :=
  !(m.seconds == 0)

def google.protobuf.Duration.has_nanos (m : google.protobuf.Duration) : _root_.Bool :=
  !(m.nanos == 0)
