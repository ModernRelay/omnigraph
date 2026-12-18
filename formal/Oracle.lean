import GQ.Oracle.Protocol
import GQ.Wire.Schema

/-- Answer requests until standard input ends. -/
partial def serve (stdin stdout : IO.FS.Stream) : IO Unit := do
  let line ← stdin.getLine
  if line.isEmpty then return
  if line.any (fun c => !c.isWhitespace) then
    stdout.putStrLn (GQ.Oracle.answerLine line)
    stdout.flush
  serve stdin stdout

/-- `gq-oracle` answers one request per line of standard input.
`gq-oracle --wire-schema` prints the wire schema its decoders were derived
from, and `gq-oracle --witnesses` every witness the library defines. -/
def main (args : List String) : IO UInt32 := do
  match args with
  | [] =>
    serve (← IO.getStdin) (← IO.getStdout)
    pure 0
  | ["--wire-schema"] =>
    IO.println GQ.Wire.schema
    pure 0
  | ["--witnesses"] =>
    IO.println (Lean.toJson GQ.witnesses).compress
    pure 0
  | _ =>
    IO.eprintln "usage: gq-oracle [--wire-schema | --witnesses]"
    pure 2
