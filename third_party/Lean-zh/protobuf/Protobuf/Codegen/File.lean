module

public import Protobuf.Codegen.Emit
public import Protobuf.Utils

/-!
Lean source for the types one `.proto` file declares.
-/

public section

namespace Protobuf.Codegen

open google.protobuf

private structure RawMessage where
  parts : List String
  desc : DescriptorProto

/-- Messages in declaration order, each before its nested messages. Map entry
messages are synthesized by protoc and have no Lean type of their own. -/
private partial def collectMessages (parent : List String) (msgs : Array DescriptorProto) :
    Except String (Array RawMessage) := do
  let mut out := #[]
  for msg in msgs do
    let name ← match msg.name with
      | some name => pure name
      | none => throw "message descriptor is missing its name"
    let parts := parent ++ [name]
    unless Analyze.isMapEntryMessage msg do
      out := out.push { parts, desc := msg }
    out := out ++ (← collectMessages parts msg.nested_type)
  pure out

private def enumsOf (parent : List String) (enums : Array EnumDescriptorProto) :
    Except String (Array (List String × EnumDescriptorProto)) :=
  enums.mapM fun e =>
    match e.name with
    | some name => pure (parent ++ [name], e)
    | none => throw "enum descriptor is missing its name"

private partial def collectNestedEnums (parent : List String) (msgs : Array DescriptorProto) :
    Except String (Array (List String × EnumDescriptorProto)) := do
  let mut out := #[]
  for msg in msgs do
    let parts := parent ++ [msg.name.getD ""]
    out := out ++ (← enumsOf parts msg.enum_type)
    out := out ++ (← collectNestedEnums parts msg.nested_type)
  pure out

/-- Declarations for every enum, message, and oneof in `file`: enums first,
then messages and oneofs ordered so that each follows the types its fields
use. Types that refer to each other are emitted as one mutual group. -/
def fileBody (file : FileDescriptorProto) : Except String String := do
  let proto3 ← match file.syntax with
    | some "proto3" => pure true
    | some "proto2" | none => pure false
    | some other => throw s!"{file.name.getD "?"}: syntax {other} is not supported"
  let package := nameParts (file.package.getD "")
  let enums := (← enumsOf package file.enum_type) ++ (← collectNestedEnums package file.message_type)
  let rawMessages ← collectMessages package file.message_type

  -- Oneof membership does not depend on recursion, so a first pass over the
  -- messages yields the dependency graph that decides it.
  let drafts ← rawMessages.mapM fun raw => Analyze.message proto3 (fun _ => false) raw.parts raw.desc
  let messageNames := drafts.map (·.fullName)
  let messageSet := messageNames.foldl (fun set name => set.insert name ()) (∅ : Std.HashMap String Unit)
  let oneofs := drafts.flatMap (·.oneofs)
  let nodes := messageNames ++ oneofs.map (·.fullName)
  let mut deps : Std.HashMap String (Array String) := {}
  for draft in drafts do
    let fieldDeps := draft.fields.filterMap fun field =>
      match field.shape with
      | .singular _ (.message _ name) | .repeated (.message _ name) _
      | .map _ (.message _ name) _ => if messageSet.contains name then some name else none
      | _ => none
    -- A oneof is its own node; its members reach the message through it.
    deps := deps.insert draft.fullName (fieldDeps ++ draft.oneofs.map (·.fullName))
  for oneof in oneofs do
    let memberDeps := oneof.members.filterMap fun member =>
      match member.type with
      | .message _ fullName => if messageSet.contains fullName then some fullName else none
      | _ => none
    deps := deps.insert oneof.fullName memberDeps
  let sccs := (nodes.topoSortSCCHash deps).reverse

  let mut sccOf : Std.HashMap String Nat := {}
  for index in [:sccs.size] do
    for name in sccs[index]! do
      sccOf := sccOf.insert name index
  let rawByName := rawMessages.foldl (fun map raw => map.insert (dotted raw.parts) raw)
    (∅ : Std.HashMap String RawMessage)
  let oneofByName := oneofs.foldl (fun map oneof => map.insert oneof.fullName oneof)
    (∅ : Std.HashMap String Oneof)

  let mut blocks := #[]
  for (parts, e) in enums do
    blocks := blocks.push (← Emit.enum (← Analyze.enum parts e))
  for index in [:sccs.size] do
    let mut group : Emit.Group := { messages := #[], oneofs := #[] }
    for name in sccs[index]! do
      if let some raw := rawByName[name]? then
        let recursive := fun (other : String) => sccOf[other]? == some index
        group := { group with
          messages := group.messages.push (← Analyze.message proto3 recursive raw.parts raw.desc) }
      else if let some oneof := oneofByName[name]? then
        group := { group with oneofs := group.oneofs.push oneof }
      else
        throw s!"{file.name.getD "?"}: no declaration for {name}"
    blocks := blocks.push (Emit.group group)
  pure ("\n\n".intercalate blocks.toList)

end Protobuf.Codegen
