import GQ.Spec.Bind
import GQ.Spec.Eval

/-!
Running a read: its parameters bound by the binding rule (`GQ.Spec.Bind`),
its term evaluated on one snapshot, its rows read through its result
columns.
-/

namespace GQ

/-- A read's answer: its rows, each the cells of the result columns in
order, and whether their order is the read's (`Term.ordered`). -/
def run (kernels : Kernels) (snap : Snapshot) (clock : String) (read : Read)
    (args : List (String × Literal)) : Except Error (List (List Value) × Bool) := do
  let params ← bindParams kernels clock read.params read.defaults args
  let scope : Scope := { snap, kernels, params, clock }
  let rows ← eval { scope, recs := [] } [] read.term
  pure (rows.map fun row => read.result.cols.map fun c => (row.get? c.name).getD .null,
    read.term.ordered)

end GQ
