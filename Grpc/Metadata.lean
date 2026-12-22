module

import CommonUtils.Codecs.Base64
public import Http2.Bytes
public import Grpc.Status
public import Http2.Header

public section

namespace Grpc

namespace Ascii

def isLowercaseHeaderNameChar (c : Char) : Bool :=
  c.isLower || c.isDigit || c == '-' || c == '_' || c == '.'

/-- Byte-level form of `isLowercaseHeaderNameChar`.  Every accepted character
is one-byte ASCII, while every byte in a non-ASCII UTF-8 encoding is rejected. -/
@[inline] private def isLowercaseHeaderNameByte (byte : UInt8) : Bool :=
  (97 <= byte && byte <= 122) || (48 <= byte && byte <= 57) ||
    byte == 45 || byte == 95 || byte == 46

private def validHeaderNameBytesFrom (name : String) (index : Nat) : Bool :=
  if h : index < name.utf8ByteSize then
    let byte := name.getUTF8Byte ⟨index⟩ (by
      simpa only [String.Pos.Raw.lt_iff, String.byteIdx_rawEndPos] using h)
    if isLowercaseHeaderNameByte byte then
      validHeaderNameBytesFrom name (index + 1)
    else
      false
  else
    true
termination_by name.utf8ByteSize - index

/-- Allocation-free executable header-name validation over cached UTF-8
bytes.  Empty names remain invalid. -/
def validHeaderNameByteIndexed (name : String) : Bool :=
  !name.isEmpty && validHeaderNameBytesFrom name 0

/-- The character-level specification remains the logical definition used by
proofs; generated code uses the differential-tested byte-indexed scan. -/
@[implemented_by validHeaderNameByteIndexed]
def validHeaderName (name : String) : Bool :=
  !name.isEmpty && name.all isLowercaseHeaderNameChar

def isVisible (c : Char) : Bool :=
  let n := c.toNat
  0x20 <= n && n <= 0x7e

private def visibleStringBytesFrom (value : String) (index : Nat) : Bool :=
  if h : index < value.utf8ByteSize then
    let byte := value.getUTF8Byte ⟨index⟩ (by
      simpa only [String.Pos.Raw.lt_iff, String.byteIdx_rawEndPos] using h)
    if 0x20 <= byte && byte <= 0x7e then
      visibleStringBytesFrom value (index + 1)
    else
      false
  else
    true
termination_by value.utf8ByteSize - index

/-- Allocation-free executable visible-ASCII validation over cached UTF-8
bytes.  The empty string remains valid. -/
def isVisibleStringByteIndexed (value : String) : Bool :=
  visibleStringBytesFrom value 0

/-- Character-level visible-ASCII specification.  Generated code uses the
differential-tested byte-indexed scan. -/
@[implemented_by isVisibleStringByteIndexed]
def isVisibleString (value : String) : Bool :=
  value.all isVisible

end Ascii

namespace Base64

open CommonUtils.Codecs.Base64

def encodeBytes (bytes : ByteArray) : String :=
  encodeStd bytes

def encodeBytesUnpadded (bytes : ByteArray) : String :=
  encodeStdUnpadded bytes

-- Preserve the first gRPC diagnostic for inputs rejected by the shared decoder.
private def decodeError : List Char → String
  | a :: b :: c :: d :: rest =>
    if Internal.value .std a ≥ 64 || Internal.value .std b ≥ 64 then
      "invalid base64 character"
    else if c == '=' && d != '=' then
      "invalid base64 padding"
    else if (c != '=' && Internal.value .std c ≥ 64) || (d != '=' && Internal.value .std d ≥ 64) then
      "invalid base64 character"
    else if d == '=' then
      "base64 padding before end"
    else
      decodeError rest
  | _ => "invalid base64 character"

def decodeBytes (value : String) : Except String ByteArray :=
  if value.length % 4 = 1 then
    .error "base64 length is invalid"
  else
    let decoded := decodeStdPermissive? value <|> do
      -- A single missing pad in a two-pad suffix is also accepted.
      guard (value.length % 4 == 3 && value.endsWith "=")
      decodeStdPermissive? (value.push '=')
    match decoded with
    | some bytes => .ok bytes
    | none => .error (decodeError value.toList)

-- Optional padding and ignored trailing bits preserve every strict decoding.
private theorem permissive_of_strict {padding : Padding} {value : String} {bytes : ByteArray}
    (h : decode? { padding } value = some bytes) :
    decodeStdPermissive? value = some bytes := by
  suffices ∀ budget out cs, Internal.decodeAux { padding } budget out cs = .ok bytes →
      Internal.decodeAux .stdPermissive budget out cs = .ok bytes by
    have hlen : ¬ value.length > 4 * ((value.length + 2) / 3) := by omega
    simp only [decodeStdPermissive?, decode?, decodeBounded, Profile.stdPermissive,
      Bool.false_eq_true, hlen, ↓reduceIte, Except.toOption] at h ⊢
    split at h
    · rename_i e
      cases h
      exact congrArg Except.toOption (this _ _ _ e)
    · contradiction
  intro budget out cs heq
  fun_induction Internal.decodeAux { padding } budget out cs <;> try contradiction
  case case1 => exact heq
  case case12 hd _ _ _ _ hv hb _ _ _ ih =>
    rw [Internal.decodeAux, ite_eq_right hd]
    dsimp only
    rw [ite_eq_right (by exact hv), ite_eq_right hb]
    exact ih heq
  all_goals
    simp [Internal.decodeAux, Internal.readOne, Internal.readTwo, Profile.stdPermissive,
      not_or, *] at *
    repeat' first | contradiction | split at heq
    simp_all <;> rw [ite_eq_right (by omega), ite_eq_right (by omega)]

/-- Base64 decoding inverts the padded encoder. -/
theorem decodeBytes_encodeBytes (bytes : ByteArray) :
    decodeBytes (encodeBytes bytes) = .ok bytes := by
  rw [encodeBytes, decodeBytes, ite_eq_right (by rw [encodeStd_length]; omega),
    permissive_of_strict (padding := .required) (decodeStd?_encodeStd bytes)]
  rfl

/-- Base64 decoding inverts the unpadded encoder used for `-bin` metadata. -/
theorem decodeBytes_encodeBytesUnpadded (bytes : ByteArray) :
    decodeBytes (encodeBytesUnpadded bytes) = .ok bytes := by
  rw [encodeBytesUnpadded, decodeBytes, ite_eq_right (by rw [encodeStdUnpadded_length]; omega),
    permissive_of_strict (padding := .omitted) (decodeStdUnpadded?_encodeStdUnpadded bytes)]
  rfl

end Base64

namespace Metadata

/-- Whether a field carries gRPC binary metadata. -/
def isBinary (header : Http2.Header) : Bool :=
  header.name.endsWith "-bin"

private def binaryKey (name : String) : String :=
  let key := Http2.Header.normalizeName name
  if key.endsWith "-bin" then key else key ++ "-bin"

def insertBinary (metadata : Http2.Headers) (name : String) (bytes : ByteArray) : Http2.Headers :=
  metadata.insert (binaryKey name) (Base64.encodeBytesUnpadded bytes)

private def binaryValues (value : String) : List String :=
  value.splitOn ","

private def decodeBinaryValue (name value : String) : Except String ByteArray :=
  match Base64.decodeBytes value with
  | .ok bytes => .ok bytes
  | .error err => .error s!"invalid binary gRPC metadata {name}: {err}"

private def decodeBinaryHeaderValue (name value : String) : Except String (Array ByteArray) :=
  (binaryValues value).foldlM (init := #[]) fun values part => do
    pure (values.push (← decodeBinaryValue name part))

def getBinaryAll (metadata : Http2.Headers) (name : String) : Except String (Array ByteArray) :=
  let key := binaryKey name
  (metadata.getAll key).foldlM (init := #[]) fun values value => do
    pure (values.append (← decodeBinaryHeaderValue key value))

def getBinary? (metadata : Http2.Headers) (name : String) : Except String (Option ByteArray) := do
  pure (← getBinaryAll metadata name)[0]?

private def knownPseudoHeader (name : String) : Bool :=
  name == ":method"
    || name == ":scheme"
    || name == ":path"
    || name == ":authority"
    || name == ":status"

def validHeaderName (name : String) : Bool :=
  if name.startsWith ":" then
    knownPseudoHeader name
  else
    Ascii.validHeaderName name

private def forbiddenHttp2HeaderName (name : String) : Bool :=
  name == "connection"
    || name == "keep-alive"
    || name == "proxy-connection"
    || name == "transfer-encoding"
    || name == "upgrade"

/-- Validate the HTTP/2 pseudo-header layout before ordinary header values.
This is exposed as the first stage of metadata validation so proved fused
consumers can retain the exact `validate` error precedence. -/
def validatePseudoHeaders (metadata : Http2.Headers) : Except Status Unit := do
  let _ ← metadata.foldlM (init := (false, (#[] : Array String))) fun state header => do
    let (seenRegular, seenPseudo) := state
    let name := header.name
    if name.startsWith ":" then
      if seenRegular then
        throw (Status.invalidArgument s!"HTTP/2 pseudo-header {name} appeared after regular metadata")
      else if seenPseudo.contains name then
        throw (Status.invalidArgument s!"duplicate HTTP/2 pseudo-header {name}")
      else
        pure (seenRegular, seenPseudo.push name)
    else
      pure (true, seenPseudo)
  pure ()

def validateHeader (header : Http2.Header) : Except Status Unit := do
  if !validHeaderName header.name then
    throw (Status.invalidArgument s!"invalid gRPC metadata name {header.name}")
  if forbiddenHttp2HeaderName header.name then
    throw (Status.invalidArgument s!"HTTP/2 connection-specific metadata is forbidden: {header.name}")
  if isBinary header then
    match decodeBinaryHeaderValue header.name header.value with
    | .ok _ => pure ()
    | .error err => throw (Status.invalidArgument err)
  else if Ascii.isVisibleString header.value then
    pure ()
  else
    throw (Status.invalidArgument s!"invalid ASCII gRPC metadata value for {header.name}")

private theorem validateHeader_eq_visible_of_plainName (header : Http2.Header)
    (hvalid : validHeaderName header.name = true)
    (hconnection : header.name ≠ "connection")
    (hkeepAlive : header.name ≠ "keep-alive")
    (hproxyConnection : header.name ≠ "proxy-connection")
    (htransferEncoding : header.name ≠ "transfer-encoding")
    (hupgrade : header.name ≠ "upgrade")
    (hbinary : isBinary header = false) :
    validateHeader header =
      if Ascii.isVisibleString header.value then
        .ok ()
      else
        .error (Status.invalidArgument
          s!"invalid ASCII gRPC metadata value for {header.name}") := by
  simp [validateHeader, hvalid, forbiddenHttp2HeaderName, hconnection,
    hkeepAlive, hproxyConnection, htransferEncoding, hupgrade, hbinary]
  <;> split <;> rfl

/-- Fixed managed-request names bypass name, forbidden-header, and binary
validation; their exact remaining validation is the visible-string check. -/
theorem validateHeader_eq_visible_of_fixedRequestName (header : Http2.Header)
    (hname :
      header.name = "te" ∨
      header.name = ":path" ∨
      header.name = ":method" ∨
      header.name = ":scheme" ∨
      header.name = ":status" ∨
      header.name = ":authority" ∨
      header.name = "content-type" ∨
      header.name = "grpc-timeout" ∨
      header.name = "x-request-id" ∨
      header.name = "grpc-encoding" ∨
      header.name = "authorization" ∨
      header.name = "content-length" ∨
      header.name = "grpc-accept-encoding") :
    validateHeader header =
      if Ascii.isVisibleString header.value then
        .ok ()
      else
        .error (Status.invalidArgument
          s!"invalid ASCII gRPC metadata value for {header.name}") := by
  cases header with
  | mk name value =>
      rcases hname with hname | hname | hname | hname | hname | hname | hname |
        hname | hname | hname | hname | hname | hname
      all_goals simp only at hname
      all_goals subst name
      all_goals apply validateHeader_eq_visible_of_plainName
      all_goals simp only [isBinary]
      all_goals try simp [validHeaderName, knownPseudoHeader,
        Ascii.validHeaderName, Ascii.isLowercaseHeaderNameChar]
      all_goals rw [String.endsWith_eq_endsWith_toSlice,
        String.Slice.endsWith_string_eq_false_iff]
      all_goals simp
      all_goals decide

@[expose] def validate (metadata : Http2.Headers) : Except Status Unit := do
  validatePseudoHeaders metadata
  metadata.forM validateHeader

/-- The public validation sequence is pseudo-header layout first, followed by
ordinary name/value validation in array order. -/
theorem validate_eq_stages (metadata : Http2.Headers) :
    validate metadata = (do
      validatePseudoHeaders metadata
      metadata.forM validateHeader) := rfl

end Metadata

end Grpc
