import GQ.Oracle.Kernels
import GQ.Spec.Run
import GQ.Wire.Codec
import GQ.Witness

/-!
The oracle's protocol: one request per line on standard input, one answer per
line on standard output, until the input ends. A request is a checked read as
the compiler exports it, the snapshot it runs on, and the caller's arguments.
-/

namespace GQ.Oracle

open Lean (FromJson ToJson Json)

inductive Request where
  /-- One read on one snapshot, with the caller's arguments; `clock` is the
  reserved parameter `now()` reads. -/
  | read (read : Read) (snapshot : Snapshot) (args : List (String × Literal)) (clock : String)
  /-- The reads of the witness `name`, compiled, on its graph: each is
  evaluated and the witness's claims are checked over the answers. -/
  | witness (name : String) (snapshot : Snapshot) (reads : List Read) (clock : String)
  /-- The binding rule alone (`GQ.Spec.Bind`): whether these declarations,
  with their defaults, accept these arguments. -/
  | binding (params : List (String × PropType)) (defaults : List (String × Literal))
      (args : List (String × Literal)) (clock : String)
  deriving FromJson

inductive Answer where
  /-- The read's rows, each the cells of its result columns in order. -/
  | rows (rows : List (List Value)) (ordered : Bool)
  | runtime (code : String) (what : String)
  | input (what : String)
  | unsupported (what : String)
  /-- A witness's claims that do not hold; none when the witness shows what
  it states. -/
  | claims (failed : List String)
  /-- The binding rule's verdict on a set of arguments, with its reason
  where it refuses them. -/
  | binding (accepted : Bool) (why : String)
  /-- The request did not decode: a defect of the bridge, never a verdict. -/
  | malformed (what : String)
  deriving ToJson

def answerRead (snapshot : Snapshot) (clock : String) (read : Read)
    (args : List (String × Literal)) : Answer :=
  match run kernels snapshot clock read args with
  | .ok (rows, ordered) => .rows rows ordered
  | .error (.runtime code what) => .runtime code.code what
  | .error (.input what) => .input what
  | .error (.unsupported what) => .unsupported what

def answer : Request → Answer
  | .read read snapshot args clock => answerRead snapshot clock read args
  | .witness name snapshot reads clock =>
    match witnesses.find? (·.name == name) with
    | none => .malformed s!"no witness `{name}`"
    | some witness =>
      .claims (witness.failedClaims (reads.map fun read =>
        (read.name, (run kernels snapshot clock read []).map (·.1))))
  | .binding params defaults args clock =>
    match bindParams kernels clock params defaults args with
    | .ok _ => .binding true ""
    | .error (.input why) => .binding false why
    | .error (.unsupported what) => .unsupported what
    | .error (.runtime code what) => .runtime code.code what

def answerLine (line : String) : String :=
  let answer := match Json.parse line >>= FromJson.fromJson? (α := Request) with
    | .ok request => answer request
    | .error e => .malformed e
  (ToJson.toJson answer).compress

end GQ.Oracle
