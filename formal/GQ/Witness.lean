import Lean.Data.Json
import GQ.Spec.Observe
import GQ.Proof.Bounds

/-!
Witnesses: for a theorem, the smallest graph on which the thing it talks
about can be seen, with the reads that show it.

A witness holds its reads as GQ text and nothing else of them. The harness
compiles that text with the Omnigraph parser and type checker, exports the
core terms, and this library evaluates them on the witness's graph: no term
is transcribed by hand. Each witness is then written out as a GQT case with
the answers this evaluator gave (`crates/omnigraph-gqt/cases/formal_*.gqt`),
where the engine and the reference interpreter must return them too.

A witness also states what it shows as claims: two of its reads give the same
answer, or do not, under a named observation. The claims are checked on the
compiled terms' answers, so a witness that stops showing its point fails.
-/

namespace GQ

open Lean (ToJson)

deriving instance ToJson for Observation

/-- Two reads of a witness give the same answer under `observation`, or
(`same = false`) do not. -/
structure Claim where
  observation : Observation
  left : String
  right : String
  same : Bool
  deriving ToJson, Repr

structure Witness where
  /-- The case's file stem, after `formal_`. -/
  name : String
  /-- The theorems the witness is a case of. -/
  theorems : List String
  notes : List String
  /-- The `.pg` schema. -/
  schema : String
  /-- The graph, one load line per node and edge. -/
  seed : List String
  /-- The reads, each a name and its GQ text. -/
  queries : List (String × String)
  claims : List Claim
  deriving ToJson, Repr

/-- A theorem's name, checked to exist. -/
macro "theorem% " id:ident : term => `(toString (``$id : Lean.Name))

private def friends : String := "node Person { handle: String @key }
edge Knows: Person -> Person"

/-- Ann knows Bob through two edges and Cy through one; Bob knows Cy and Ann
through one edge each. -/
private def parallelEdges : List String := [
  "{\"type\":\"Person\",\"data\":{\"handle\":\"ann\"}}",
  "{\"type\":\"Person\",\"data\":{\"handle\":\"bob\"}}",
  "{\"type\":\"Person\",\"data\":{\"handle\":\"cy\"}}",
  "{\"edge\":\"Knows\",\"from\":\"ann\",\"to\":\"bob\"}",
  "{\"edge\":\"Knows\",\"from\":\"ann\",\"to\":\"bob\"}",
  "{\"edge\":\"Knows\",\"from\":\"ann\",\"to\":\"cy\"}",
  "{\"edge\":\"Knows\",\"from\":\"bob\",\"to\":\"cy\"}",
  "{\"edge\":\"Knows\",\"from\":\"bob\",\"to\":\"ann\"}"]

private def hop (name source edge : String) : String × String :=
  (name, s!"query {name}() \{
    match \{ $s: Person, $s {edge} $d, $s.handle = \"{source}\" }
    return \{ $d.handle as $friend }
}")

private def hopExists (name edge : String) : String × String :=
  (name, s!"query {name}() \{
    match \{ $s: Person, let $found = exists \{ $d: Person, $s {edge} $d, $d.handle = \"cy\" }, $s.handle = \"ann\" }
    return \{ $found as $knows_cy }
}")

private def hopBelowCut (name edge : String) : String × String :=
  (name, s!"query {name}() \{
    match \{
        $s: Person,
        let $found = exists \{
            from \{
                match \{ $d: Person, $s {edge} $d }
                return \{ $d.handle as $friend }
                order \{ $d.handle }
                limit 2
            },
            $friend = \"cy\",
        },
        $s.handle = \"ann\",
    }
    return \{ $found as $cy_among_first_two }
}")

/-- The single hop with and without its edge, over parallel edges. -/
def edgeCollapse : Witness where
  name := "edge_collapse"
  theorems := [theorem% GQ.edge_collapse_set, theorem% GQ.edge_collapse_exists,
    theorem% GQ.edge_collapse_bag_iff]
  notes := [
    "`$s $e:knows $d` returns one row per edge, `$s knows $d` one row per friend.",
    "Ann knows Bob through two edges, so her edge rows hold Bob twice: the two forms are the",
    "same set of rows and different bags. Bob has no parallel edge, so his are the same bag.",
    "Under `exists`, which reads the set, the forms agree while `$e` is not read. Below an",
    "ordered `limit` they do not: the second Bob takes the row Cy would have had."]
  schema := friends
  seed := parallelEdges
  queries := [
    hop "ann_edge_rows" "ann" "$e:knows",
    hop "ann_friend_rows" "ann" "knows",
    hop "bob_edge_rows" "bob" "$e:knows",
    hop "bob_friend_rows" "bob" "knows",
    hopExists "cy_by_an_edge" "$e:knows",
    hopExists "cy_as_a_friend" "knows",
    hopBelowCut "cy_among_the_first_two_edge_rows" "$e:knows",
    hopBelowCut "cy_among_the_first_two_friends" "knows"]
  claims := [
    ⟨.set, "ann_edge_rows", "ann_friend_rows", true⟩,
    ⟨.bag, "ann_edge_rows", "ann_friend_rows", false⟩,
    ⟨.bag, "bob_edge_rows", "bob_friend_rows", true⟩,
    ⟨.list, "cy_by_an_edge", "cy_as_a_friend", true⟩,
    ⟨.list, "cy_among_the_first_two_edge_rows", "cy_among_the_first_two_friends", false⟩]

private def documents : String := "node Doc { slug: String @key year: I32 published: Bool }"

/-- A is the newest and a draft; B and C are published. -/
private def threeDocuments : List String := [
  "{\"type\":\"Doc\",\"data\":{\"slug\":\"A\",\"year\":2025,\"published\":false}}",
  "{\"type\":\"Doc\",\"data\":{\"slug\":\"B\",\"year\":2024,\"published\":true}}",
  "{\"type\":\"Doc\",\"data\":{\"slug\":\"C\",\"year\":2023,\"published\":true}}"]

private def cutThenFilter (name : String) (k : Nat) : String × String :=
  (name, s!"query {name}() \{
    match \{
        from \{
            match \{ $d: Doc }
            return \{ $d.slug as $slug, $d.published as $published, $d.year as $year }
            order \{ $d.year desc }
            limit {k}
        },
        $published = true,
    }
    return \{ $slug as $document }
    order \{ $year desc }
}")

private def filterThenCut (name : String) (k : Nat) : String × String :=
  (name, s!"query {name}() \{
    match \{ $d: Doc, $d.published = true }
    return \{ $d.slug as $document }
    order \{ $d.year desc }
    limit {k}
}")

/-- A filter on either side of an ordered limit. -/
def filterAgainstCut : Witness where
  name := "filter_against_an_ordered_limit"
  theorems := [theorem% GQ.filter_cut_iff, theorem% GQ.filter_take_iff,
    theorem% GQ.opFilter_cut_ok]
  notes := [
    "The newest document is a draft. Taking the newest two and then keeping the published",
    "ones returns B; keeping the published ones and then taking the newest two returns B and",
    "C: the limit refills from a row the other order never returns. With a limit of three no",
    "row is left to refill from, and the two orders agree."]
  schema := documents
  seed := threeDocuments
  queries := [
    cutThenFilter "published_among_the_newest_two" 2,
    filterThenCut "newest_two_published" 2,
    cutThenFilter "published_among_the_newest_three" 3,
    filterThenCut "newest_three_published" 3]
  claims := [
    ⟨.list, "published_among_the_newest_two", "newest_two_published", false⟩,
    ⟨.list, "published_among_the_newest_three", "newest_three_published", true⟩]

/-- `limit` without `order`. -/
def limitWithoutOrder : Witness where
  name := "limit_without_order"
  theorems := [theorem% GQ.opCut_perm, theorem% GQ.tieSort_eq_of_perm, theorem% GQ.tie_eq_iff]
  notes := [
    "A `limit` with no `order` takes the first rows of the tie rule's order, the identity of",
    "each reference column, so it returns the same rows whatever order a scan yields them in:",
    "the same two documents as the read that orders by the key."]
  schema := documents
  seed := threeDocuments.reverse
  queries := [
    ("first_two", "query first_two() {
    match { $d: Doc }
    return { $d.slug as $document }
    limit 2
}"),
    ("first_two_by_slug", "query first_two_by_slug() {
    match { $d: Doc }
    return { $d.slug as $document }
    order { $d.slug }
    limit 2
}")]
  claims := [⟨.bag, "first_two", "first_two_by_slug", true⟩]

/-- Every witness, each emitted as one GQT case. -/
def witnesses : List Witness := [edgeCollapse, filterAgainstCut, limitWithoutOrder]

/-- The claims of `witness` that do not hold over its reads' answers, each
described; a claim that names no read of the witness is one of them. -/
def Witness.failedClaims (witness : Witness)
    (answers : List (String × Except Error (List (List Value)))) : List String :=
  witness.claims.filterMap fun claim =>
    match answers.find? (·.1 == claim.left), answers.find? (·.1 == claim.right) with
    | some (_, left), some (_, right) =>
      if agrees claim.observation left right == claim.same then none
      else some s!"`{claim.left}` and `{claim.right}` were claimed {if claim.same then "the same" else "different"} as a {repr claim.observation}"
    | _, _ => some s!"a claim names a read the witness does not hold: `{claim.left}`, `{claim.right}`"

end GQ
