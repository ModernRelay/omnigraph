import Lean
import Feed
import Transitions
import Decisions

/- Keep the proof dependency check separate from the model. -/
open Lean in
run_cmd do
  let env ← getEnv
  let mut checked : Nat := 0
  for (name, info) in env.constants do
    if (`Omnigraph).isPrefixOf name && info.isTheorem then
      for dep in ← collectAxioms name do
        unless #[``propext, ``Classical.choice, ``Quot.sound].contains dep do
          throwError "{name} depends on {dep}"
      checked := checked + 1
  if checked == 0 then throwError "No policy theorems found"
  logInfo m!"Verified dependencies of {checked} theorem declarations"
