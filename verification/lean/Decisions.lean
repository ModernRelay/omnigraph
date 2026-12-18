import Model

/-! The fixed and generated tables use the same request population. Keep the
rule IDs outside the permit model so IDs cannot influence the Boolean. -/
namespace Omnigraph

private def reasons (grants : List (Action × String)) : String :=
  let named := grants.map fun (a, id) => (id, (actions.lookup a).get!)
  let ordered := named.mergeSort fun l r =>
    decide (l.1 < r.1 ∨ (l.1 = r.1 ∧ l.2 ≤ r.2))
  String.intercalate "," (ordered.map fun (id, a) => s!"{id}/{a}")

def advisory (rules : List NamedRule) (hasProtected hasNamedProtected : Bool) : String :=
  let p := compile (rules.map Prod.snd)
  let domain := advisoryDomain hasProtected hasNamedProtected
  let label : Branch → String
    | .protected => "protected"
    | .unprotected => "unprotected"
  let action := fun a => (actions.lookup a).get!
  let rows := (violations p (seesRows p) domain).map fun (who, e) =>
    let op := action e.op.transferAction
    let ids := reasons (supportingGrants rules who e)
    s!"{who},{op},{label e.source},{label e.target},{ids}"
  if rows.isEmpty then "-" else String.intercalate "|" rows

private def authority (p : Policy) (rules : List NamedRule) : String :=
  let rows := (escalations p).map fun (who, scope) =>
    let label := if scope == .cluster then "cluster" else "graph"
    s!"{who},{label},{reasons (escalationGrants rules who scope)}"
  if rows.isEmpty then "-" else String.intercalate "|" rows

private def infrastructure (p : Policy) (rules : List NamedRule) : String :=
  let rows := (infrastructureTrust p).map fun who =>
    s!"{who},{reasons (infrastructureGrants p rules who)}"
  if rows.isEmpty then "-" else String.intercalate "|" rows

/-- Each actor's aggregate bit precedes its request bits. IDs follow in the
order of allowed requests only. A refusal in the permit fragment has no ID. -/
def decisions (k : Kind) (rules : List NamedRule) (names : List String := ["main"]) :
    String := Id.run do
  unless rules.all (fun (_, r) => r.valid k) do return "rejected"
  let p := compile (rules.map Prod.snd)
  let branches := [none, some (classify names "main"), some (classify names "scratch")]
  let bit := fun (b : Bool) => if b then '1' else '0'
  let mut bits := ""
  let mut ids := []
  for who in ["member", "other", "unknown"] do
    bits := bits.push (bit (mayAct p who (!names.isEmpty)))
    for (a, _) in actions do
      for s in branches do
        for t in branches do
          let allowed := allows p who a s t
          bits := bits.push (bit allowed)
          if allowed then
            ids := (matched rules who a s t).getD "<unmatched>" :: ids
  let reasons := if ids.isEmpty then "-" else String.intercalate "," ids.reverse
  let witnesses := advisory rules (!names.isEmpty) (names.any (· != "main"))
  return s!"{bits} {reasons} {witnesses} {authority p rules} {infrastructure p rules}"

end Omnigraph
