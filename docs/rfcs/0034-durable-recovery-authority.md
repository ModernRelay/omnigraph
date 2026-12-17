# RFC 0034: Durable recovery authority and outcomes

> **Archived. Do not edit.** This page records what was proposed and why it was
> replaced. It does not describe current behavior. To reopen the idea, propose a
> new RFC. The full text is in this file's Git history.

**Outcome:** replaced by Server runtime and online deployment before any of it was
built. That RFC merged this one, RFC 0035, RFC 0036 and Server lifecycle and
online deployment into one design.

## Problem

At the time, a graph write changed its tables first and published the graph
after. A crash between the two left work that was only partly visible. Some of it
could be finished safely. Some of it had to be undone, which can overwrite newer
data from another writer. One recovery call chose between the two, so its caller
could not know which power it was using.

## Proposal

- One recovery implementation in the engine, used at startup, by an operator and
  by a running server.
- The caller chooses how much recovery may do: only look, open for writing without
  recovering, finish work forward, or undo work.
- Automatic recovery only finishes work forward, and only when the stored record
  proves the result. Undoing needs a special permit, given only offline, with
  every server for the graph stopped.
- Recovery handles one unfinished operation at a time, in an order taken from
  stored data. It never splits an operation that covers several tables.
- Each result says, for each kind of stored state, whether it is unchanged, changed
  or unknown. A lost answer is unknown until the state is read again.
- Refreshing a view never changes stored data.

## Why it was replaced

- RFC 0067, Detached table commits, and its follow-up, Detached-only tables,
  removed the problem. A write prepares its tables where no reader can see them,
  and publishes once. A failed write leaves nothing to undo, so most of this
  recovery machinery had no purpose.
- This RFC had set detached commits aside as a change that needed its own study,
  because they affect history, branches and cleanup.

## Kept by the replacement

- An unknown outcome is never treated as a failure, and never gives permission to
  run the operation again.
- An interrupted operation is settled from its own stored record. A newer state of
  the graph does not prove that it failed.
- A lock inside one process does not keep another process out.

## Rejected within the proposal

- **Let a refresh also repair the graph.** Reading fresh data and undoing writes
  need different authority and fail in different ways.
- **A lease alone as the lock for the leader.** A paused holder can wake up after
  the lease ends and finish a commit it had prepared. A lease protects only if
  every commit checks a number that rises with each new holder.
- **Check the table's newest version just before or after undoing.** Another
  writer can commit right after the first check. The second check finds the damage
  when it is done.
- **Separate code for recovery at startup and in a running server.** Every new kind
  of write would need two classifiers that must stay the same.
- **Run the interrupted request again.** Recovery shows the state of the graph. It
  does not show whether the caller already saw success.
- **A stored queue of recovery jobs.** The work can be found from the records that
  already exist.
