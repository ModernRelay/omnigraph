import Temporal

/-! Change feed authorization (E6, read:5). The input is the remaining
first-parent history of a validated position at a fixed cut. Each block
counts the matching rows still to deliver, including zero for a commit
that only advances the cursor. -/
namespace Omnigraph.Feed
open Temporal

structure Block where
  id : Nat
  author : String
  rows : Nat

/-- Only a boundary supplies a durable cursor. A partial page must resume
inside the same commit, even if the next caller or policy is different. -/
inductive Page where
  | boundary (done pending : List Block)
  | midBlock (done : List Block) (current : Block) (sent : Nat) (tail : List Block)

def Page.prepend (b : Block) : Page → Page
  | .boundary done pending => .boundary (b :: done) pending
  | .midBlock done current sent tail => .midBlock (b :: done) current sent tail

def Page.blocks : Page → List Block
  | .boundary done _ => done
  | .midBlock done current sent _ => done ++ [{ current with rows := sent }]

def Page.pending : Page → List Block
  | .boundary _ rest => rest
  | .midBlock _ current sent tail => { current with rows := current.rows - sent } :: tail

def canRead (v : View) (who : Actor) (branch : String) : Bool :=
  reads v.grants who (classify v.protectedNames branch)

def walk (can : String → Bool) (budget : Nat) : List Block → Page
  | [] => .boundary [] []
  | b :: bs =>
    if budget = 0 ∨ can b.author = false then .boundary [] (b :: bs)
    else if b.rows ≤ budget then (walk can (budget - b.rows) bs).prepend b
    else .midBlock [] b budget bs

/-- A poll cannot pass an unreadable first commit, even on a token. -/
def poll (v : View) (who : Actor) (branch : String) (budget : Nat) (history : List Block) :
    Option Page :=
  if canRead v who branch ∧ 0 < budget then
    match walk (canRead v who) budget history with
    | .boundary [] (_ :: _) => none
    | page => some page
  else none

/-- Splitting inside a commit preserves its identity, author and every
remaining row. A cursor names exactly the suffix after completed commits. -/
def Page.accountsFor (history : List Block) : Page → Prop
  | .boundary done rest => history = done ++ rest
  | .midBlock done current sent tail =>
    history = done ++ current :: tail ∧ 0 < sent ∧ sent < current.rows

private theorem walk_spec (can : String → Bool) (budget : Nat) (history : List Block) :
    let page := walk can budget history
    page.accountsFor history ∧ ∀ b ∈ page.blocks, can b.author := by
  induction history generalizing budget with
  | nil => simp [walk, Page.accountsFor, Page.blocks]
  | cons b bs ih =>
    simp only [walk]
    split
    · simp [Page.accountsFor, Page.blocks]
    · rename_i allowed
      have grant : can b.author = true := by simp_all
      split
      · specialize ih (budget - b.rows)
        cases h : walk can (budget - b.rows) bs <;>
          simp [h, Page.prepend, Page.accountsFor, Page.blocks, grant] at ih ⊢ <;> exact ih
      · simp [Page.accountsFor, Page.blocks, grant]
        omega

/-- Every successful poll preserves order without skipping and requires
both the requested branch and every delivered block's authoring branch. -/
theorem authorized_prefix {v : View} {who : Actor} {branch : String} {budget : Nat}
    {history : List Block} {page : Page} (ok : poll v who branch budget history = some page) :
    page.accountsFor history ∧ canRead v who branch ∧
      ∀ b ∈ page.blocks, canRead v who b.author := by
  have spec := walk_spec (canRead v who) budget history
  unfold poll at ok
  split at ok
  · rename_i grant
    split at ok
    · contradiction
    · cases ok
      exact ⟨spec.1, grant.1, spec.2⟩
  · contradiction

theorem denied_first {v : View} {who : Actor} {b : Block}
    (denied : canRead v who b.author = false) (branch : String) (budget : Nat) (tail : List Block) :
    poll v who branch budget (b :: tail) = none := by
  simp [poll, walk, denied]

/-- For a poll with work remaining, granting both reads suffices for
progress. Later restrictions and the choice of positive limit cannot
turn that same position into a denial. -/
theorem poll_allowed_iff (v : View) (who : Actor) (branch : String) (b : Block)
    (tail : List Block) {budget : Nat} (positive : 0 < budget) :
    (poll v who branch budget (b :: tail)).isSome ↔
      canRead v who branch ∧ canRead v who b.author := by
  cases requested : canRead v who branch <;> cases authored : canRead v who b.author <;>
    simp [poll, positive, requested, walk, Nat.ne_of_gt positive, authored]
  by_cases enough : b.rows ≤ budget
  · cases walk (canRead v who) (budget - b.rows) tail <;> simp [enough, Page.prepend]
  · simp [enough]

/-- A token is a position, regardless of which reader obtained it. -/
theorem revoked_mid_commit {v : View} {who : Actor} {b : Block}
    (denied : canRead v who b.author = false) (branch : String) (budget sent : Nat)
    (done tail : List Block) :
    poll v who branch budget (Page.midBlock done b sent tail).pending = none :=
  denied_first (b := { b with rows := b.rows - sent }) denied branch budget tail

/-- Appending an unreadable commit cannot take away a prefix that fit,
including when the last readable row used the entire budget. -/
private theorem walk_stops (can : String → Bool) (budget : Nat) (completed : List Block)
    (bad : Block) (tail : List Block) (denied : can bad.author = false)
    (fit : walk can budget completed = .boundary completed []) :
    walk can budget (completed ++ bad :: tail) = .boundary completed (bad :: tail) := by
  induction completed generalizing budget with
  | nil => simp [walk, denied]
  | cons b bs ih =>
    simp only [List.cons_append, walk] at fit ⊢
    split at fit
    · simp at fit
    · rename_i grant
      split at fit
      · rename_i enough
        have rest : walk can (budget - b.rows) bs = .boundary bs [] := by
          cases h : walk can (budget - b.rows) bs <;> simp [h, Page.prepend] at fit ⊢
          exact fit
        simp [grant, enough, ih _ rest, Page.prepend]
      · contradiction

/-- The reader can checkpoint a nonempty completed prefix. The same
reader under the same policy is then refused at that exact cursor. -/
theorem stop_before_denial {v : View} {who : Actor} {branch : String} {budget : Nat}
    {first bad : Block} {more : List Block} (tail : List Block)
    (fit : poll v who branch budget (first :: more) = some (.boundary (first :: more) []))
    (denied : canRead v who bad.author = false) :
    poll v who branch budget (first :: more ++ bad :: tail) =
      some (.boundary (first :: more) (bad :: tail)) ∧
    poll v who branch budget (bad :: tail) = none := by
  refine ⟨?_, denied_first denied branch budget tail⟩
  unfold poll at fit ⊢
  split at fit
  · rename_i grant
    rw [ite_eq_left grant]
    split at fit
    · contradiction
    · rw [walk_stops _ _ _ _ tail denied (Option.some.inj fit)]
  · contradiction

end Omnigraph.Feed
