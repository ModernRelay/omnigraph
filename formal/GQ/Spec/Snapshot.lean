import GQ.Spec.Term

/-!
One snapshot (the query language RFC, axiom A2): the nodes and edges of every type, the
schema facts an operator reads (each type's stable type id, each edge type's
endpoint types, the system columns' spellings), and nothing else. A read
observes one `Snapshot` for its whole evaluation; no operator takes a second.
-/

namespace GQ

/-- A row: named cells in column order. A name bound twice reads as its last
binding. -/
abbrev Row := List (String × Value)

namespace Row

/-- The cell `name` holds, when the row has the column. -/
def get? (row : Row) (name : String) : Option Value :=
  (row.reverse.find? (·.1 == name)).map (·.2)

/-- The row with `name` holding `value`: in place where the column exists,
appended otherwise. -/
def set : Row → String → Value → Row
  | [], name, value => [(name, value)]
  | (n, v) :: rest, name, value =>
    if n == name then (n, value) :: rest else (n, v) :: set rest name value

def names (row : Row) : List String := row.map (·.1)

def values (row : Row) : List Value := row.map (·.2)

end Row

structure Node where
  id : String
  props : List (String × Value)
  deriving DecidableEq, Repr, Inhabited

structure Edge where
  id : String
  src : String
  dst : String
  props : List (String × Value)
  deriving DecidableEq, Repr, Inhabited

structure NodeTable where
  name : String
  typeId : Nat
  rows : List Node
  deriving Repr, Inhabited

structure EdgeTable where
  name : String
  typeId : Nat
  /-- The node type every edge of this type starts at. -/
  srcType : String
  /-- The node type every edge of this type ends at. -/
  dstType : String
  rows : List Edge
  deriving Repr, Inhabited

/-- The spellings a property access reads identity and endpoints through. -/
structure SystemColumns where
  id : String
  src : String
  dst : String
  edgeType : String
  deriving Repr, Inhabited

structure Snapshot where
  system : SystemColumns
  nodes : List NodeTable
  edges : List EdgeTable
  deriving Repr, Inhabited

namespace Snapshot

def nodeTable? (snap : Snapshot) (name : String) : Option NodeTable :=
  snap.nodes.find? (·.name == name)

def edgeTable? (snap : Snapshot) (name : String) : Option EdgeTable :=
  snap.edges.find? (·.name == name)

def node? (snap : Snapshot) (type id : String) : Option Node :=
  (snap.nodeTable? type).bind (·.rows.find? (·.id == id))

def edge? (snap : Snapshot) (type id : String) : Option Edge :=
  (snap.edgeTable? type).bind (·.rows.find? (·.id == id))

/-- The stable type id of a node type: `0`, which no accepted type has, for
a name the snapshot does not declare. -/
def nodeTypeId (snap : Snapshot) (name : String) : Nat :=
  ((snap.nodeTable? name).map (·.typeId)).getD 0

def nodeRef (snap : Snapshot) (type id : String) : Value :=
  .ref false (snap.nodeTypeId type) type id

/-- How many edges the snapshot holds: the bound on a traversal's depth. -/
def edgeCount (snap : Snapshot) : Nat :=
  (snap.edges.map (·.rows.length)).sum

end Snapshot

end GQ
