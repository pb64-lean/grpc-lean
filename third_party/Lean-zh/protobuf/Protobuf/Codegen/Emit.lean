module

public import Protobuf.Codegen.Model

/-!
Lean source for enums, oneofs, and messages.

The emitted declarations are ordinary Lean. Every reference to a core
declaration is root-qualified, because generated source has no macro hygiene
and a schema may declare `Option`, `Bool`, or a field named `pure`. Schema
types are referenced by their full names, which is how the members of a mutual
group see each other, and references into `Protobuf.Encoding` are left as
written; only a schema that declared that exact namespace path could capture
either.

Each message `T` provides `T.encode`, `T.decode`, their `WithOptions` forms,
`T.merge`, `T.«Default.Value»`, an `Inhabited` instance, presence predicates
`T.has_<field>`, and `T.<field>D` readers for optional fields. The remaining
generated functions connect a type to the fields of other messages.
-/

public section

namespace Protobuf.Codegen.Emit

private def enc : String := "Protobuf.Encoding"
private def gen : String := "Protobuf.Encoding.Generated"
private def pureT : String := "_root_.Pure.pure"
private def throwT : String := "_root_.MonadExcept.throw"
private def someT : String := "_root_.Option.some"
private def noneT : String := "_root_.Option.none"
private def boolT : String := "_root_.Bool"
private def natT : String := "_root_.Nat"

private def exceptOf (type : String) : String :=
  s!"_root_.Except {enc}.ProtoError {type}"

private def optionOf (type : String) : String :=
  s!"(_root_.Option {type})"

private def arrayOf (type : String) : String :=
  s!"(_root_.Array {type})"

private def joinLines (lines : Array String) : String :=
  "\n".intercalate lines.toList

/-- Indents every nonempty line of `text`. -/
private def indent (width : Nat) (text : String) : String :=
  let pad := "".pushn ' ' width
  "\n".intercalate ((text.splitOn "\n").map fun line => if line.isEmpty then line else pad ++ line)

private def mutualBlock (decls : Array String) : String :=
  if decls.isEmpty then "" else "mutual\n\n" ++ "\n\n".intercalate decls.toList ++ "\n\nend"

private def structUpdate (target field value : String) : String :=
  "{ " ++ target ++ " with " ++ field ++ " := " ++ value ++ " }"

private def unknownFieldsType : String :=
  s!"_root_.Std.HashMap {natT} {arrayOf (enc ++ ".ProtoVal")}"

/-! ### Enums -/

/-- Enum numbers are written as the unsigned form of their 32-bit value, which
an `Int32` literal reads back as the signed number. -/
private def enumNumber (number : Int32) : String :=
  toString number.toUInt32.toNat

def enumDecl (e : Enum) : String :=
  let ctors := e.values.map fun value => s!"  | {value.ident}"
  joinLines (#[s!"inductive {declName e.parts} where"] ++ ctors ++
    #["  | «Unknown.Value» (raw : _root_.Int32)", "  deriving _root_.BEq"])

/-- The value numbered zero, or an unknown zero when the enum has none. -/
private def enumZero (e : Enum) : String :=
  let ref := typeRef e.parts
  match e.values.find? (·.number == 0) with
  | some value => s!"{ref}.{value.ident}"
  | none => s!"{ref}.«Unknown.Value» 0"

def enumInhabitedFunctions (e : Enum) : Array String :=
  #[s!"partial def {declName e.parts}.«Default.Value» : {typeRef e.parts} :=\n  {enumZero e}"]

def enumInhabitedInstances (e : Enum) : Array String :=
  #[s!"instance {declName e.parts}.instInhabited? : _root_.Inhabited {typeRef e.parts} :=\n  ⟨{enumZero e}⟩"]

def enumFunctions (e : Enum) : Except String (Array String) := do
  let decl := declName e.parts
  let ref := typeRef e.parts
  -- Aliases share a number; decoding yields the first value declared for it.
  let mut seen : Array Int32 := #[]
  let mut fromAlts := #[]
  for value in e.values do
    if seen.contains value.number then
      unless e.allowAlias do
        throw s!"enum {dotted e.parts}: value {value.name} reuses number {value.number} without allow_alias"
    else
      seen := seen.push value.number
      fromAlts := fromAlts.push s!"  | {enumNumber value.number} => {ref}.{value.ident}"
  let toAlts := e.values.map fun value => s!"  | {ref}.{value.ident} => {enumNumber value.number}"
  let valueT := s!"{enc}.ProtoVal"
  let messageT := s!"{enc}.Message"
  pure #[
    joinLines (#[s!"partial def {decl}.toInt32 : {ref} → _root_.Int32"] ++ toAlts ++
      #[s!"  | {ref}.«Unknown.Value» raw => raw"]),
    joinLines (#[s!"partial def {decl}.fromInt32 : _root_.Int32 → {ref}"] ++ fromAlts ++
      #[s!"  | raw => {ref}.«Unknown.Value» raw"]),
    joinLines #[
      s!"partial def {decl}.isKnown : {ref} → {boolT}",
      s!"  | {ref}.«Unknown.Value» _ => {boolT}.false",
      s!"  | _ => {boolT}.true"],
    joinLines #[
      s!"partial def {decl}.builder : {ref} → {exceptOf valueT} := fun val =>",
      s!"  {enc}.ProtoVal.ofVarint_int32 ({ref}.toInt32 val)"],
    joinLines #[
      s!"partial def {decl}.decoder? : {messageT} → {natT} → {exceptOf (optionOf ref)} := fun msg fieldNum => do",
      s!"  let value? ← {enc}.Message.getVarint_int32? msg fieldNum",
      s!"  return value?.map {ref}.fromInt32"],
    joinLines #[
      s!"partial def {decl}.decoder_rep : {messageT} → {natT} → {exceptOf (arrayOf ref)} := fun msg fieldNum => do",
      s!"  let values ← {enc}.Message.getRepeatedVarint_int32 msg fieldNum",
      s!"  return values.map {ref}.fromInt32"],
    joinLines #[
      s!"partial def {decl}.decoder_rep_packed : {messageT} → {natT} → {exceptOf (arrayOf ref)} := fun msg fieldNum => do",
      s!"  let values ← {enc}.Message.getPackedVarint_int32 msg fieldNum",
      s!"  return values.map {ref}.fromInt32"]
  ]

/-- A schema marks an element deprecated without saying when, so `since`, which
the attribute requires, names the schema as the source. -/
def enumAttributes (e : Enum) : Array String :=
  let ref := declName e.parts
  let own := if e.deprecated then #[s!"attribute [deprecated \"protobuf: deprecated enum\" (since := \"schema\")] {ref}"] else #[]
  own ++ e.values.filterMap fun value =>
    if value.deprecated then
      some s!"attribute [deprecated \"protobuf: deprecated field\" (since := \"schema\")] {ref}.{value.ident}"
    else none

/-! ### Oneofs -/

def oneofDecl (o : Oneof) : String :=
  let ref := typeRef o.parts
  let ctors := o.members.map fun member => s!"  | {member.ident} : {member.type.leanType} → {ref}"
  joinLines (#[s!"inductive {declName o.parts} where"] ++ ctors)

/-- A chain of `if field == n then … else …` over `cases`, ending in `last`. -/
private def dispatch (record : String) (cases : Array (Nat × String)) (last : String) : String :=
  if cases.isEmpty then
    last
  else
    let branches := cases.mapIdx fun index (number, body) =>
      let head := if index == 0 then "if" else "else if"
      s!"{head} {record}.fieldNum == {number} then\n{indent 2 body}"
    joinLines branches ++ "\nelse\n" ++ indent 2 last

def oneofFunctions (o : Oneof) : Array String :=
  let decl := declName o.parts
  let ref := typeRef o.parts
  let messageT := s!"{enc}.Message"
  let ctor (member : OneofMember) : String := s!"{ref}.{member.ident}"
  let toAlts := o.members.map fun member =>
    s!"  | {ctor member} x => {gen}.memberMessage {member.number} ({member.type.builder} x)"
  let validateCases := o.members.map fun member =>
    let read := match member.type with
      | .message mref _ => s!"{mref}.decoderWithOptions? options depth recordMsg {member.number}"
      | type => s!"{type.decoder?} recordMsg {member.number}"
    (member.number, s!"let _ ← {read}\nreturn {boolT}.true")
  let decodeCases := o.members.map fun member =>
    let missing := s!"{throwT} ({enc}.ProtoError.userError \"\")"
    let body := match member.type with
      | .message mref _ => joinLines #[
          s!"let {someT} value ← {mref}.decoderWithOptions? options depth recordMsg {member.number}",
          s!"  | {missing}",
          "match st with",
          s!"| {someT} ({ctor member} old) => return {someT} ({ctor member} ({mref}.merge old value))",
          s!"| _ => return {someT} ({ctor member} value)"]
      | type => joinLines #[
          s!"let {someT} value ← {type.decoder?} recordMsg {member.number}",
          s!"  | {missing}",
          s!"return {someT} ({ctor member} value)"]
    (member.number, body)
  let mergeAlts := o.members.map fun member =>
    match member.type with
    | .message mref _ =>
        s!"  | {someT} ({ctor member} old), {someT} ({ctor member} new) => {someT} ({ctor member} ({mref}.merge old new))"
    | _ =>
        s!"  | {someT} ({ctor member} _), {someT} ({ctor member} new) => {someT} ({ctor member} new)"
  #[
    joinLines (#[
      s!"partial def {decl}.toMessageWithOptions : {enc}.EncodeOptions → {ref} → {exceptOf messageT} := fun options val =>",
      "  match val with"] ++ toAlts),
    joinLines #[
      s!"partial def {decl}.toMessage : {ref} → {exceptOf messageT} :=",
      s!"  {ref}.toMessageWithOptions {enc}.EncodeOptions.default"],
    joinLines #[
      s!"partial def {decl}.validateRecordWithOptions : {enc}.DecodeOptions → {natT} → {enc}.Record → {exceptOf boolT} := fun options depth record => do",
      s!"  let recordMsg := {enc}.Message.mk #[record]",
      indent 2 (dispatch "record" validateCases s!"return {boolT}.false")],
    joinLines #[
      s!"partial def {decl}.validateRecord : {enc}.Record → {exceptOf boolT} :=",
      s!"  {ref}.validateRecordWithOptions {enc}.DecodeOptions.default 0"],
    -- Records are read in wire order: a later member replaces an earlier one,
    -- and repeated occurrences of one message-valued member merge.
    joinLines #[
      s!"partial def {decl}.fromMessageWithOptions? : {enc}.DecodeOptions → {natT} → {messageT} → {exceptOf (optionOf ref)} := fun options depth msg =>",
      s!"  msg.records.foldlM (init := ({noneT} : _root_.Option {ref})) fun st r => do",
      s!"    let recordMsg := {enc}.Message.mk #[r]",
      s!"    {gen}.orUnknown (do",
      indent 6 (dispatch "r" decodeCases "return st") ++ ") (fun _ => st)"],
    joinLines #[
      s!"partial def {decl}.fromMessage? : {messageT} → {exceptOf (optionOf ref)} :=",
      s!"  {ref}.fromMessageWithOptions? {enc}.DecodeOptions.default 0"],
    joinLines (#[
      s!"partial def {decl}.merge : _root_.Option {ref} → _root_.Option {ref} → _root_.Option {ref}"] ++
      mergeAlts ++ #[
      s!"  | old, {noneT} => old",
      s!"  | _, {someT} new => {someT} new"])
  ]

/-! ### Messages -/

def messageDecl (m : Message) : String :=
  let fields := m.fields.map fun field => s!"  {field.ident} : {field.leanType} := {field.ctorDefault}"
  joinLines (#[s!"structure {declName m.parts} where"] ++ fields ++
    #[s!"  «Unknown.Fields» : {unknownFieldsType} := " ++ "{}"])

def messageInhabitedFunctions (m : Message) : Array String :=
  let fields := m.fields.map fun field => s!"    {field.ident} := {field.defaultValue}"
  #[joinLines (#[
    s!"partial def {declName m.parts}.«Default.Value» : {typeRef m.parts} :=",
    "  {"] ++ fields ++ #[
    "    «Unknown.Fields» := _root_.Std.HashMap.emptyWithCapacity 8 }"])]

def messageInhabitedInstances (m : Message) : Array String :=
  let ref := typeRef m.parts
  #[s!"instance {declName m.parts}.instInhabited? : _root_.Inhabited {ref} :=\n  ⟨{ref}.«Default.Value»⟩"]

private def requiredMessage (m : Message) (field : Field) (phase : String) : String :=
  s!"{throwT} ({enc}.ProtoError.missingRequiredField \"required field `{dotted m.parts}.{field.name}` is missing when {phase} the message\")"

private def encodeField (m : Message) (field : Field) : String :=
  let value := s!"val.{field.ident}"
  let number := field.number
  match field.shape with
  | .singular .implicit type =>
      s!"let msg ← if {type.isZero value} then {pureT} msg else {gen}.set {number} ({type.builder} {value}) msg"
  | .singular .explicit type =>
      s!"let msg ← {gen}.setOption {number} (_root_.Option.mapM {type.builder} {value}) msg"
  | .singular .required type =>
      if type.isMessage then joinLines #[
        s!"let msg ← match {value} with",
        s!"  | {someT} fieldValue => {gen}.set {number} ({type.builder} fieldValue) msg",
        s!"  | {noneT} => {requiredMessage m field "building"}"]
      else
        s!"let msg ← {gen}.set {number} ({type.builder} {value}) msg"
  | .repeated type packed =>
      let setter := if packed then "setPacked" else "setRepeated"
      s!"let msg ← if {value}.isEmpty then {pureT} msg else {gen}.{setter} {number} (_root_.Array.mapM {type.builder} {value}) msg"
  | .map key valueType _ =>
      s!"let msg ← if {value}.isEmpty then {pureT} msg else {gen}.setRepeated {number} ({gen}.mapEntries options.deterministic {value}.toArray {key.builder} {valueType.builder}) msg"
  | .oneof ref =>
      s!"let msg ← {gen}.addOneof ({ref}.toMessageWithOptions options) {value} msg"

/-- Required scalar and enum fields are stored directly, so their presence on
the wire is tracked in a bitmap while decoding. -/
private def requiredStrict (m : Message) : Array Field :=
  m.fields.filter fun field =>
    match field.shape with
    | .singular .required type => !type.isMessage
    | _ => false

private def decodeField (m : Message) (field : Field) : Option (Nat × String) :=
  let number := field.number
  let current := s!"st.{field.ident}"
  let withField (value : String) : String := structUpdate "st" field.ident value
  let seenAfter :=
    match (requiredStrict m).findIdx? (·.name == field.name) with
    | some index => s!"seen.set! {index} {boolT}.true"
    | none => "seen"
  match field.shape with
  | .oneof _ => none
  | .singular presence type =>
      match type with
      | .message ref _ => some (number, joinLines #[
          s!"let value ← {ref}.decoderWithOptions? options depth recordMsg {number}",
          s!"return ({withField s!"{gen}.mergeOption {ref}.merge {current} value"}, seen)"])
      | _ =>
          if presence == .explicit then some (number, joinLines #[
            s!"let value? ← {type.decoder?} recordMsg {number}",
            s!"return ({withField "value?"}, seen)"])
          else some (number, joinLines #[
            s!"let value? ← {type.decoder?} recordMsg {number}",
            "match value? with",
            s!"| {someT} value => return ({withField "value"}, {seenAfter})",
            s!"| {noneT} => return (st, seen)"])
  | .repeated type _ =>
      -- Scalar readers accept packed and unpacked records alike.
      let read := match type with
        | .message ref _ => s!"{ref}.decoderRepWithOptions options depth recordMsg {number}"
        | _ => s!"{type.decoderRep} recordMsg {number}"
      some (number, joinLines #[
        s!"let values ← {read}",
        s!"return ({withField s!"{current} ++ values"}, seen)"])
  | .map key valueType _ =>
      let readValue := match valueType with
        | .message ref _ =>
            s!"{enc}.Message.getMergedValidWith? entry 2 (fun entryMsg fieldNum => {ref}.decoderWithOptions? options (depth + 1) entryMsg fieldNum) {ref}.merge"
        | _ => s!"{enc}.Message.getLastValidWith? entry 2 {valueType.decoder?}"
      some (number, joinLines #[
        s!"let entries ← {enc}.Message.getExpandedMessageWithOptions options (depth + 1) recordMsg {number}",
        s!"let map ← entries.foldlM (init := {current}) fun map entry => do",
        s!"  let key? ← {enc}.Message.getLastValidWith? entry 1 {key.decoder?}",
        s!"  let value? ← {readValue}",
        s!"  return map.insert (key?.getD {key.zero}) (value?.getD {valueType.zero})",
        s!"return ({withField "map"}, seen)"])

private def oneofRefs (m : Message) : Array (Field × String) :=
  m.fields.filterMap fun field =>
    match field.shape with
    | .oneof ref => some (field, ref)
    | _ => none

private def decodeFunction (m : Message) : String :=
  let decl := declName m.parts
  let ref := typeRef m.parts
  let stateT := s!"({ref} × _root_.Array {boolT})"
  let required := requiredStrict m
  let cases := m.fields.filterMap fun field =>
    (decodeField m field).map fun (number, body) =>
      (number, s!"{gen}.orUnknown (do\n{indent 2 body}) unknown")
  -- A record no ordinary field claims is offered to each oneof, which decodes
  -- its own members afterwards in wire order.
  let fallback := (oneofRefs m).foldr (init := s!"{pureT} (unknown ())") fun (_, oneofRef) rest =>
    s!"{gen}.oneofRecord ({oneofRef}.validateRecordWithOptions options depth r) (st, seen) (fun _ =>\n{indent 2 rest}) unknown"
  let requiredChecks := (required.mapIdx fun index field => joinLines #[
      s!"  if !seen[{index}]! then",
      s!"    {requiredMessage m field "decoding"}"]) ++
    m.fields.filterMap fun field =>
      match field.shape with
      | .singular .required (.message ..) => some (joinLines #[
          s!"  if st.{field.ident}.isNone then",
          s!"    {requiredMessage m field "decoding"}"])
      | _ => none
  let oneofDecodes := (oneofRefs m).map fun (field, oneofRef) =>
    "  let st := " ++ structUpdate "st" field.ident s!"(← {oneofRef}.fromMessageWithOptions? options depth msg)"
  joinLines (#[
    s!"partial def {decl}.fromMessageWithOptions : {enc}.DecodeOptions → {natT} → {enc}.Message → {exceptOf ref} := fun options depth msg => do",
    s!"  let acc ← msg.records.foldlM (init := (((_root_.Inhabited.default : {ref}), _root_.Array.replicate {required.size} {boolT}.false) : {stateT})) fun acc r => do",
    "    let st := acc.1",
    "    let seen := acc.2",
    s!"    let recordMsg := {enc}.Message.mk #[r]",
    s!"    let unknown : _root_.Unit → {stateT} := fun _ =>",
    "      (" ++ structUpdate "st" "«Unknown.Fields»" s!"{gen}.keepUnknown st.«Unknown.Fields» r" ++ ", seen)",
    indent 4 (dispatch "r" cases fallback),
    "  let st := acc.1",
    "  let seen := acc.2"] ++ requiredChecks ++ oneofDecodes ++ #["  return st"])

private def mergeField (field : Field) : String :=
  let a := s!"a.{field.ident}"
  let b := s!"b.{field.ident}"
  match field.shape with
  | .map .. => s!"{a}.union {b}"
  | .oneof ref => s!"{ref}.merge {a} {b}"
  | .repeated .. => s!"{a} ++ {b}"
  | .singular presence type =>
      match type with
      | .message ref _ => s!"{gen}.mergeOption {ref}.merge {a} {b}"
      | _ =>
          match presence with
          | .implicit => s!"if {type.isZero b} then {a} else {b}"
          | .required => b
          | .explicit => s!"{b} <|> {a}"

private def directPlan (m : Message) (useDirect : Bool) : String :=
  let decl := declName m.parts
  let ref := typeRef m.parts
  let planT := s!"{enc}.Direct.Plan"
  let header :=
    s!"partial def {decl}.«_pb$directPlanWithOptions» : {enc}.EncodeOptions → {ref} → {exceptOf planT} := fun options val => do"
  if !useDirect then
    joinLines #[
      header,
      s!"  let msg ← {ref}.toMessageWithOptions options val",
      s!"  {enc}.Direct.Plan.ofMessage msg"]
  else
    let direct := s!"{enc}.Direct"
    let unit := "(_root_.Pure.pure () : _root_.Binary.Put)"
    let parts := m.fields.mapIdx fun index field =>
      let value := s!"val.{field.ident}"
      let number := field.number
      let child := s!"child{index}"
      match field.shape with
      | .singular _ (.scalar s) =>
          let (size, put) := match s with
            | .bool =>
                (s!"{direct}.varintFieldSize {number} (if {value} then 1 else 0)",
                 s!"{direct}.putVarintField {number} (if {value} then 1 else 0)")
            | .string =>
                (s!"{direct}.stringFieldSize {number} {value}",
                 s!"{direct}.putStringField {number} {value}")
            | _ =>
                (s!"{direct}.varintFieldSize {number} {value}.toNat",
                 s!"{direct}.putVarintField {number} {value}.toNat")
          ((none : Option String),
           s!"(if {s.isZero value} then 0 else {size})",
           s!"(if {s.isZero value} then {unit} else {put})")
      | .singular _ (.message cref _) =>
          (some s!"  let {child} ← _root_.Option.mapM ({cref}.«_pb$directPlanWithOptions» options) {value}",
           s!"(match {child} with | {noneT} => 0 | {someT} plan => {direct}.messageFieldSize {number} plan)",
           s!"(match {child} with | {noneT} => {unit} | {someT} plan => {direct}.putMessageField {number} plan)")
      | .repeated (.message cref _) _ =>
          (some s!"  let {child} ← _root_.Array.mapM ({cref}.«_pb$directPlanWithOptions» options) {value}",
           s!"({child}.foldl (init := 0) fun total plan => total + {direct}.messageFieldSize {number} plan)",
           s!"({child}.forM fun plan => {direct}.putMessageField {number} plan)")
      | _ => (none, "0", unit)
    let setups := parts.filterMap (·.1)
    let sizes := parts.map (·.2.1)
    let puts := parts.map (·.2.2)
    let size := " + ".intercalate ("0" :: sizes.toList ++ ["unknownPlan.size"])
    -- Each field writes into the buffer the previous one returned.
    let putSteps := puts.mapIdx fun index put => s!"      let (_, out{index + 1}) := {put} out{index}"
    joinLines (#[header] ++ setups ++ #[
      s!"  let unknownPlan ← {enc}.Direct.Plan.ofUnknownFields options val.«Unknown.Fields»",
      "  return {",
      s!"    size := {size}",
      "    put := fun out0 =>"] ++ putSteps ++ #[
      s!"      unknownPlan.put out{puts.size} " ++ "}"])

def messageFunctions (m : Message) (useDirect : Bool) : Array String :=
  let decl := declName m.parts
  let ref := typeRef m.parts
  let messageT := s!"{enc}.Message"
  let encodeFields := m.fields.map fun field => indent 2 (encodeField m field)
  let mergeFields := m.fields.map fun field => s!"    {field.ident} := {mergeField field}"
  let encodeBody :=
    if useDirect then #[
      s!"  let plan ← {ref}.«_pb$directPlanWithOptions» options x",
      s!"  return {enc}.Direct.Plan.run plan"]
    else #[
      s!"  return _root_.Binary.Put.run (_root_.Binary.Encode.put (← {ref}.toMessageWithOptions options x))"]
  let optionalReaders := m.fields.filterMap fun field =>
    match field.shape with
    | .singular presence type =>
        if presence == .explicit || type.isMessage then
          some (joinLines #[
            s!"partial def {decl}.{quotePart (field.name ++ "D")} (m : {ref}) : {type.leanType} :=",
            s!"  m.{field.ident}.getD _root_.Inhabited.default"])
        else none
    | _ => none
  #[
    joinLines (#[
      s!"partial def {decl}.toMessageWithOptions : {enc}.EncodeOptions → {ref} → {exceptOf messageT} := fun options val => do",
      s!"  let msg := {enc}.Message.emptyWithCapacity {m.fields.size}"] ++ encodeFields ++ #[
      s!"  let msg := {enc}.Message.wire_mapWithOptions options msg val.«Unknown.Fields»",
      s!"  {enc}.Message.validate msg",
      "  return msg"]),
    joinLines #[
      s!"partial def {decl}.toMessage : {ref} → {exceptOf messageT} :=",
      s!"  {ref}.toMessageWithOptions {enc}.EncodeOptions.default"],
    joinLines #[
      s!"partial def {decl}.builder : {ref} → {exceptOf (enc ++ ".ProtoVal")} := fun val => do",
      s!"  let m ← {ref}.toMessage val",
      s!"  {enc}.ProtoVal.ofMessage m"],
    decodeFunction m,
    joinLines #[
      s!"partial def {decl}.fromMessage : {messageT} → {exceptOf ref} :=",
      s!"  {ref}.fromMessageWithOptions {enc}.DecodeOptions.default 0"],
    joinLines (#[
      s!"partial def {decl}.merge : {ref} → {ref} → {ref} := fun a b =>",
      "  {"] ++ mergeFields ++ #[
      s!"    «Unknown.Fields» := {enc}.merge_map a.«Unknown.Fields» b.«Unknown.Fields» " ++ "}"]),
    -- Repeated occurrences of a singular submessage merge in wire order.
    joinLines #[
      s!"partial def {decl}.decoderWithOptions? : {enc}.DecodeOptions → {natT} → {messageT} → {natT} → {exceptOf (optionOf ref)} := fun options depth msg fieldNum => do",
      s!"  let parts ← {enc}.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum",
      s!"  let values ← parts.mapM ({ref}.fromMessageWithOptions options (depth + 1))",
      "  match values.toList with",
      s!"  | first :: rest => return {someT} (rest.foldl (init := first) {ref}.merge)",
      s!"  | [] => return {noneT}"],
    joinLines #[
      s!"partial def {decl}.decoder? : {messageT} → {natT} → {exceptOf (optionOf ref)} :=",
      s!"  {ref}.decoderWithOptions? {enc}.DecodeOptions.default 0"],
    joinLines #[
      s!"partial def {decl}.decoderRepWithOptions : {enc}.DecodeOptions → {natT} → {messageT} → {natT} → {exceptOf (arrayOf ref)} := fun options depth msg fieldNum => do",
      s!"  let parts ← {enc}.Message.getExpandedMessageWithOptions options (depth + 1) msg fieldNum",
      s!"  parts.mapM ({ref}.fromMessageWithOptions options (depth + 1))"],
    joinLines #[
      s!"partial def {decl}.decoder_rep : {messageT} → {natT} → {exceptOf (arrayOf ref)} := fun msg fieldNum => do",
      s!"  let parts ← {enc}.Message.getExpandedMessage msg fieldNum",
      s!"  parts.mapM {ref}.fromMessage"],
    directPlan m useDirect,
    joinLines (#[
      s!"partial def {decl}.encodeWithOptions : {enc}.EncodeOptions → {ref} → {exceptOf "_root_.ByteArray"} := fun options x => do"] ++
      encodeBody),
    joinLines #[
      s!"partial def {decl}.encode : {ref} → {exceptOf "_root_.ByteArray"} :=",
      s!"  {ref}.encodeWithOptions {enc}.EncodeOptions.default"],
    joinLines #[
      s!"partial def {decl}.decodeWithOptions : {enc}.DecodeOptions → _root_.ByteArray → {exceptOf ref} := fun options bytes => do",
      "  options.checkMessageSize bytes.size",
      s!"  let parsed := (_root_.Binary.Get.run ({enc}.getMessageWithOptions options 0) bytes).toExcept",
      s!"  let msg ← {enc}.protoDecodeParseResultExcept parsed",
      s!"  {ref}.fromMessageWithOptions options 0 msg"],
    joinLines #[
      s!"partial def {decl}.decode : _root_.ByteArray → {exceptOf ref} :=",
      s!"  {ref}.decodeWithOptions {enc}.DecodeOptions.default"]
  ] ++ optionalReaders

private def memberReaders (m : Message) (field : Field) (oneof : Oneof) : Array String :=
  let decl := declName m.parts
  let ref := typeRef m.parts
  let oref := typeRef oneof.parts
  oneof.members.flatMap fun (member : OneofMember) =>
    -- With a single member, any present state holds that member.
    let present :=
      if oneof.members.size == 1 then s!"m.{field.ident}.isSome"
      else s!"m.{field.ident}.any (fun c => c matches {oref}.{member.ident} _)"
    #[
      joinLines #[
        s!"def {decl}.{member.ident} (m : {ref}) : {member.type.leanType} :=",
        s!"  match m.{field.ident} with",
        s!"  | {someT} ({oref}.{member.ident} value) => value",
        "  | _ => _root_.Inhabited.default"],
      s!"def {decl}.{quotePart (member.name ++ "D")} (m : {ref}) : {member.type.leanType} :=\n  {ref}.{member.ident} m",
      s!"def {decl}.{quotePart ("has_" ++ member.name)} (m : {ref}) : {boolT} :=\n  {present}"]

private def presenceTest (field : Field) : Option String :=
  match field.shape with
  | .oneof _ => none
  | .repeated .. | .map .. => some s!"!m.{field.ident}.isEmpty"
  | .singular presence type =>
      if presence == Presence.explicit || type.isMessage then some s!"m.{field.ident}.isSome"
      else some s!"m.{field.ident} != _root_.Inhabited.default"

/-- Readers and presence predicates. These are not recursive, so they follow
the group's mutual block. -/
def messagePostFunctions (m : Message) : Array String :=
  let decl := declName m.parts
  let ref := typeRef m.parts
  let members := m.fields.flatMap fun (field : Field) =>
    match field.shape with
    | .oneof oref =>
        match m.oneofs.find? (fun (o : Oneof) => typeRef o.parts == oref) with
        | some oneof => memberReaders m field oneof
        | none => #[]
    | _ => #[]
  let presence := m.fields.filterMap fun (field : Field) =>
    (presenceTest field).map fun test =>
      s!"def {decl}.{quotePart ("has_" ++ field.name)} (m : {ref}) : {boolT} :=\n  {test}"
  members ++ presence

def messageAttributes (m : Message) : Array String :=
  let ref := declName m.parts
  let own := if m.deprecated then #[s!"attribute [deprecated \"protobuf: deprecated message\" (since := \"schema\")] {ref}"] else #[]
  own ++ m.fields.filterMap fun field =>
    if field.deprecated then
      some s!"attribute [deprecated \"protobuf: deprecated field\" (since := \"schema\")] {ref}.{field.ident}"
    else none

/-- The direct encoder writes bytes without building an intermediate message.
It covers messages made only of implicit `bool`, `string`, `uint32`, and
`uint64` fields and of repeated or unmarked singular submessages. -/
def usesDirectEncoding (m : Message) : Bool :=
  m.fields.all fun field =>
    match field.shape with
    | .singular .implicit (.scalar s) =>
        match s with
        | .bool | .string | .uint32 | .uint64 => true
        | _ => false
    | .singular .explicit (.message ..) => !field.declaredOptional
    | .repeated (.message ..) _ => true
    | _ => false

/-! ### Declaration groups -/

/-- One strongly connected group of message and oneof declarations. -/
structure Group where
  messages : Array Message
  oneofs : Array Oneof

def group (g : Group) : String :=
  let decls := g.oneofs.map oneofDecl ++ g.messages.map messageDecl
  let declText :=
    if decls.size == 1 then decls[0]! else mutualBlock decls
  let inhabitedFunctions := g.messages.flatMap messageInhabitedFunctions
  let inhabitedInstances := g.messages.flatMap messageInhabitedInstances
  let functions := g.oneofs.flatMap oneofFunctions ++
    g.messages.flatMap fun m => messageFunctions m (usesDirectEncoding m)
  let post := g.messages.flatMap fun m => messagePostFunctions m ++ messageAttributes m
  let blocks := #[declText, mutualBlock inhabitedFunctions, mutualBlock inhabitedInstances,
    mutualBlock functions] ++ post
  "\n\n".intercalate (blocks.filter (!·.isEmpty)).toList

def enum (e : Enum) : Except String String := do
  let functions ← enumFunctions e
  let blocks := #[enumDecl e, mutualBlock (enumInhabitedFunctions e),
    mutualBlock (enumInhabitedInstances e), mutualBlock functions] ++ enumAttributes e
  pure ("\n\n".intercalate (blocks.filter (!·.isEmpty)).toList)

end Protobuf.Codegen.Emit
