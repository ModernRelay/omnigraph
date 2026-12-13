import Model

/-! The fixed and generated tables use the same request population. Keep the
rule IDs outside the permit model so IDs cannot influence the Boolean. -/
namespace Omnigraph

def advisory (p : Policy) (hasProtected hasNamedProtected : Bool) : String :=
  let domain := advisoryDomain hasProtected hasNamedProtected
  let label : Branch → String
    | .protected => "protected"
    | .unprotected => "unprotected"
  match findViolation p (seesRows p) domain with
  | none => "-"
  | some (who, e) =>
    let op := match e.op with
      | .create => "branch_create"
      | .merge => "branch_merge"
      | .forkLoad => "load"
    s!"{who},{op},{label e.source},{label e.target}"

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
  let witness := advisory p (!names.isEmpty) (names.any (· != "main"))
  return s!"{bits} {reasons} {witness}"

end Omnigraph
