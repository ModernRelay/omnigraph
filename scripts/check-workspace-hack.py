#!/usr/bin/env python3
"""Hold `crates/omnigraph-workspace-hack` to the workspace members' manifests.

Cargo unifies dependency features over the packages a command selects, so two
test commands that select different packages resolve a shared dependency two
ways, and each compiles its own copy of it and of everything above it. The
workspace-hack crate names every third-party dependency a member declares,
with every feature any member asks for, and every member under `crates/` but
those in `NO_EDGE` depends on it under
`[target.'cfg(tokio_unstable)'.dev-dependencies]`. A test build that selects
one of them and carries the workspace's compiler flags then resolves the
whole third-party graph.

Without arguments the script reads manifests only and refuses:

- a third-party dependency of a member, or a feature on one, that the
  workspace-hack tables lack, and a line or a feature there that no member
  asks for; each refusal prints the line the table should hold;
- a dependency key the members use for two packages or for two incompatible
  versions: a key stands for one package at one version here, so all but one
  of those lines need a key of their own (`package = "..."`); a version
  requirement the script cannot read as one range is left to `--resolve`;
- a table line that is optional, or that names a workspace crate;
- a member under `crates/` that lacks the edge and is not in `NO_EDGE`, and an
  edge on any other member, under any key.

A member's normal and dev dependencies are normal dependencies of the
workspace-hack crate, its build dependencies are build dependencies there, and
an optional dependency counts as on. A line inside a target table stays in
that table unless every target already has it. A path dependency is a
workspace crate and is not mirrored, also when a member inherits it from
`[workspace.dependencies]`; a git dependency is mirrored with its location.

`--resolve` asks Cargo itself: it runs `cargo tree` for the whole workspace,
for the test selections CI runs and for each member that carries the edge, and
refuses a selection whose target-side graph differs from the workspace's. The
host side (build scripts and proc macros) is equal by construction and is not
compared: `cargo tree` draws one node for a package whose feature list is the
same on both sides, with the edges of the side it walked first, so a host-only
feature set shows or hides with the order of the roots.
"""

from __future__ import annotations

import re
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
HACK = "omnigraph-workspace-hack"
EDGE_CFG = "cfg(tokio_unstable)"
# Members under `crates/` whose own tests hold their manifest to no such
# dependency: `failpoint_names_guard` (omnigraph-seams) refuses every path
# dependency, and the format registry's test (omnigraph-formats) every target
# table.
NO_EDGE = ("omnigraph-seams", "omnigraph-formats")
TABLES = ("dependencies", "dev-dependencies", "build-dependencies")
MODES = ("--self-test", "--resolve")
# Member features a CI test selection turns on: the failpoint pair of
# `Test Workspace`, and with the server's `aws` every one of them.
FAILPOINT_FEATURES = "omnigraph-engine/failpoints,omnigraph-cluster/failpoints"
WORKSPACE_FEATURES = FAILPOINT_FEATURES + ",omnigraph-server/aws"
TEST_EXCLUDES = ("omnigraph-gqt", "omnigraph-gqt-served", "omnigraph-dst")

Key = tuple[str, str, str]  # (table, target cfg or "", dependency key)


def member_dirs(root: Path) -> list[Path]:
    members = tomllib.loads((root / "Cargo.toml").read_text())["workspace"]["members"]
    dirs: list[Path] = []
    for entry in members:
        dirs.extend(path for path in sorted(root.glob(entry)) if (path / "Cargo.toml").is_file())
    return dirs


def dependency_tables(manifest: dict) -> list[tuple[str, str, dict]]:
    """Every dependency table of a manifest as (table, target cfg or "", entries)."""
    found = [(table, "", manifest[table]) for table in TABLES if table in manifest]
    for cfg, tables in manifest.get("target", {}).items():
        found.extend((table, cfg, tables[table]) for table in TABLES if table in tables)
    return found


def as_table(spec: object) -> dict:
    return {"version": spec} if isinstance(spec, str) else dict(spec)


def pin(spec: dict) -> str:
    """What a line pins, as a manifest spells it: a git location or a version requirement."""
    if "git" in spec:
        return ", ".join(f'{name} = "{spec[name]}"' for name in ("git", "branch", "tag", "rev") if name in spec)
    return f'version = "{spec.get("version", "*")}"'


def compatible(pinned: str) -> str | None:
    """The one range a pin resolves in, or None where the requirement spans several or is not read here."""
    if not pinned.startswith("version = "):
        return pinned
    found = re.fullmatch(r'version = "\s*[=^~]?\s*(\d+)(?:\.(\d+))?(?:\.(\d+))?(?:[-+][^",\s]*)?\s*"', pinned)
    if not found:
        return None
    major, minor, patch = (None if part is None else int(part) for part in found.groups())
    if major:
        return f"{major}"
    if minor:
        return f"0.{minor}"
    return None if minor is None or patch is None else f"0.0.{patch}"


def ranges(pins: set[str]) -> set[str]:
    """The package versions a set of pins resolves to, as far as the pins can be read. More than one is two versions."""
    return {within for within in map(compatible, pins) if within is not None}


def resolved(key: str, spec: object, workspace_table: dict) -> dict | None:
    """A dependency line as what it asks for, or None for a workspace crate (a path dependency)."""
    spec = as_table(spec)
    features = set(spec.get("features", []))
    base = spec
    if spec.get("workspace"):
        base = as_table(workspace_table.get(key, {}))
        features |= set(base.get("features", []))
    if "path" in spec or "path" in base:
        return None
    # A member may write `default-features` beside `workspace = true`, and its value then decides.
    default = spec.get("default-features", base.get("default-features", True)) or "default" in features
    features.discard("default")
    return {"package": base.get("package", key), "pin": pin(base), "features": features, "default": default}


def wanted(root: Path, dirs: list[Path], workspace_table: dict) -> tuple[dict[Key, dict], dict[tuple[str, str], str]]:
    """The union of what the members ask of third-party crates, and the keys one table line cannot hold."""
    union: dict[Key, dict] = {}
    asked: dict[tuple[str, str], set[tuple[str, str]]] = {}
    for member in dirs:
        manifest = tomllib.loads((member / "Cargo.toml").read_text())
        if manifest["package"]["name"] == HACK:
            continue
        from_features: dict[str, set[str]] = {}
        for items in manifest.get("features", {}).values():
            for item in items:
                if "/" in item and not item.startswith("dep:"):
                    dependency, feature = item.split("/", 1)
                    from_features.setdefault(dependency.rstrip("?"), set()).add(feature)
        for table, cfg, entries in dependency_tables(manifest):
            for key, spec in entries.items():
                line = resolved(key, spec, workspace_table)
                if line is None:
                    continue
                line["features"] |= from_features.get(key, set())
                if "default" in line["features"]:
                    line["features"].discard("default")
                    line["default"] = True
                mirrored = "build-dependencies" if table == "build-dependencies" else "dependencies"
                entry = union.setdefault((mirrored, cfg, key), {"packages": set(), "pins": set(), "features": set(), "default": False})
                entry["packages"].add(line["package"])
                entry["pins"].add(line["pin"])
                entry["features"] |= line["features"]
                entry["default"] = entry["default"] or line["default"]
                asked.setdefault((mirrored, key), set()).add((line["package"], line["pin"]))
    clashes = {
        (table, key): (
            f"{header(table, '')} {key}: the members ask for "
            + " and ".join(f"{package} ({pinned})" for package, pinned in sorted(found))
            + " under this one key; a key stands for one package at one version here, so give all but one of them a"
            ' key of their own (`package = "..."`) in the member manifest and here'
        )
        for (table, key), found in asked.items()
        if len({package for package, _ in found}) > 1 or len(ranges({pinned for _, pinned in found})) > 1
    }
    for (table, cfg, key), line in list(union.items()):
        everywhere = union.get((table, "", key))
        if cfg and everywhere and line["features"] <= everywhere["features"] and everywhere["default"] >= line["default"]:
            del union[(table, cfg, key)]
    return union, clashes


def declared(root: Path, workspace_table: dict) -> tuple[dict[Key, dict], list[str]]:
    """The table's own lines, and the lines it may not hold."""
    manifest = tomllib.loads((root / "crates" / HACK / "Cargo.toml").read_text())
    found: dict[Key, dict] = {}
    refused: list[str] = []
    for table, cfg, entries in dependency_tables(manifest):
        for key, spec in entries.items():
            line = resolved(key, spec, workspace_table)
            if line is None:
                refused.append(f"{header(table, cfg)} {key}: a workspace crate; the tables hold third-party lines only; drop the line")
                continue
            if not isinstance(spec, str) and spec.get("optional"):
                refused.append(f"{header(table, cfg)} {key}: an optional line is off in every selection; drop `optional = true`")
            line["inherits"] = not isinstance(spec, str) and bool(spec.get("workspace"))
            found[(table, cfg, key)] = line
    return found, refused


def inheritable(key: str, line: dict, workspace_table: dict) -> bool:
    """Whether `{ workspace = true }` can stand for the union: the workspace entry is what the members ask for, and no more."""
    if key not in workspace_table:
        return False
    base = as_table(workspace_table[key])
    if "path" in base:
        return False
    base_features = set(base.get("features", []))
    base_default = base.get("default-features", True) or "default" in base_features
    same = line["packages"] == {base.get("package", key)} and len(ranges(line["pins"] | {pin(base)})) <= 1
    return same and base_features - {"default"} <= line["features"] and (line["default"] or not base_default)


def render(key: str, line: dict, workspace_table: dict) -> str:
    """The line the workspace-hack table should hold."""
    features = set(line["features"])
    if inheritable(key, line, workspace_table):
        base = as_table(workspace_table[key])
        if line["default"] and base.get("default-features", True) is False:
            features.add("default")
        features -= set(base.get("features", []))
        parts = ["workspace = true"]
    else:
        package = sorted(line["packages"])[0]
        chosen = sorted(line["pins"], key=lambda pinned: (len(pinned), pinned))[-1]
        if not features and line["default"] and package == key and chosen.startswith("version = "):
            return f"{key} = {chosen.removeprefix('version = ')}"
        parts = [chosen]
        if package != key:
            parts.insert(0, f'package = "{package}"')
        if not line["default"]:
            parts.append("default-features = false")
    if features:
        parts.append("features = [" + ", ".join(f'"{feature}"' for feature in sorted(features)) + "]")
    return f"{key} = {{ {', '.join(parts)} }}"


def header(table: str, cfg: str) -> str:
    return f"[target.'{cfg}'.{table}]" if cfg else f"[{table}]"


def names_hack(key: str, spec: object, workspace_table: dict) -> bool:
    """Whether a dependency line names the workspace-hack crate, under its own key, another, or the workspace table's."""
    spec = as_table(spec)
    base = as_table(workspace_table.get(key, {})) if spec.get("workspace") else spec
    return base.get("package", key) == HACK


def check(root: Path) -> tuple[list[str], str]:
    workspace_table = tomllib.loads((root / "Cargo.toml").read_text())["workspace"].get("dependencies", {})
    dirs = member_dirs(root)
    want, clashes = wanted(root, dirs, workspace_table)
    have, failures = declared(root, workspace_table)
    failures.extend(clashes[where] for where in sorted(clashes))

    for where in sorted(want):
        table, cfg, key = where
        if (table, key) in clashes:
            continue
        line = want[where]
        expected = f"{header(table, cfg)} {render(key, line, workspace_table)}"
        got = have.get(where)
        if got is None:
            package = sorted(line["packages"])[0]
            failures.append(f"missing line: {expected}" + (f" (package {package})" if package != key and package not in expected else ""))
            continue
        problems = []
        if got["package"] not in line["packages"]:
            problems.append(f"names package {got['package']}, the members name {', '.join(sorted(line['packages']))}")
        if got["features"] != line["features"]:
            extra = sorted(got["features"] - line["features"])
            lacking = sorted(line["features"] - got["features"])
            problems.append("features differ" + (f", lacks {lacking}" if lacking else "") + (f", no member asks for {extra}" if extra else ""))
        if got["default"] != line["default"]:
            problems.append(f"default features are {'on' if got['default'] else 'off'}, the members have them {'on' if line['default'] else 'off'}")
        if inheritable(key, line, workspace_table):
            if not got["inherits"]:
                problems.append("does not inherit from [workspace.dependencies]")
        elif got["inherits"]:
            problems.append("inherits a [workspace.dependencies] entry that is not what the members ask for")
        elif got["pin"] not in line["pins"]:
            problems.append(f"pins {got['pin']}, which is no member's ({'; '.join(sorted(line['pins']))})")
        if problems:
            failures.append(f"{header(table, cfg)} {key}: {'; '.join(problems)}; the line should be: {render(key, line, workspace_table)}")
    for where in sorted(set(have) - set(want)):
        table, cfg, key = where
        if (table, key) not in clashes:
            failures.append(f"{header(table, cfg)} {key}: no member declares it here; drop the line")

    for member in dirs:
        manifest = tomllib.loads((member / "Cargo.toml").read_text())
        name = manifest["package"]["name"]
        relative = member.relative_to(root)
        tables = [
            (table, cfg)
            for table, cfg, entries in dependency_tables(manifest)
            for key, spec in entries.items()
            if names_hack(key, spec, workspace_table)
        ]
        expects_edge = relative.parts[:1] == ("crates",) and name != HACK and name not in NO_EDGE
        if expects_edge and tables != [("dev-dependencies", EDGE_CFG)]:
            failures.append(
                f"{relative}/Cargo.toml ({name}): must depend on {HACK} under [target.'{EDGE_CFG}'.dev-dependencies] and nowhere else"
            )
        elif not expects_edge and tables:
            failures.append(f"{relative}/Cargo.toml ({name}): must not depend on {HACK}")

    summary = f"Workspace-hack OK ({len(want)} dependency lines mirror {len(dirs) - 1} members; the edge is on every member under crates/ but {', '.join(NO_EDGE)})."
    return failures, summary


def tree(root: Path, selection: list[str]) -> dict[str, frozenset[str]]:
    """Third-party packages of a selection's target-side graph, each with its features."""
    # Uncolored whatever CARGO_TERM_COLOR says: a colored tree wraps the `(*)`
    # of a repeated package in escape codes, and the suffix below would stay.
    command = ["cargo", "tree", "--locked", "--color", "never", "-e", "features,no-build,no-proc-macro", "--prefix", "none", "-f", "{p}\t{f}", *selection]
    run = subprocess.run(command, cwd=root, capture_output=True, text=True)
    if run.returncode != 0:
        raise SystemExit(f"{' '.join(command)} failed:\n{run.stderr}")
    packages: dict[str, set[str]] = {}
    for row in run.stdout.splitlines():
        if "\t" not in row:
            continue
        package, features = row.split("\t", 1)
        if " (/" in package or re.search(r" \([A-Za-z]:[\\/]", package):
            continue
        features = features.strip().removesuffix("(*)").strip()
        packages.setdefault(" ".join(package.split(" ")[:2]), set()).update(f for f in features.split(",") if f)
    return {name: frozenset(features) for name, features in packages.items()}


def resolve(root: Path) -> tuple[list[str], str]:
    failures: list[str] = []
    excludes = [word for name in TEST_EXCLUDES for word in ("--exclude", name)]
    selections = [
        ("Test Workspace", ["--workspace", *excludes, "--features", FAILPOINT_FEATURES]),
        ("GQT", ["-p", "omnigraph-gqt", "-p", "omnigraph-gqt-core"]),
        ("DST", ["-p", "omnigraph-dst"]),
        ("server with aws", ["-p", "omnigraph-server", "--features", "aws"]),
    ]
    for member in member_dirs(root):
        name = tomllib.loads((member / "Cargo.toml").read_text())["package"]["name"]
        if member.relative_to(root).parts[:1] == ("crates",) and name != HACK and name not in NO_EDGE:
            selections.append((f"-p {name}", ["-p", name]))
    union = tree(root, ["--workspace", "--features", WORKSPACE_FEATURES])
    for label, selection in selections:
        graph = tree(root, selection)
        for package in sorted(set(union) | set(graph)):
            if graph.get(package) != union.get(package):
                here = "not built" if package not in graph else ",".join(sorted(graph[package])) or "no feature"
                there = "not built" if package not in union else ",".join(sorted(union[package])) or "no feature"
                failures.append(f"{label} ({' '.join(selection)}): {package} is [{here}], the workspace has [{there}]")
    summary = f"Workspace-hack resolution OK ({len(selections)} test selections resolve the workspace's {len(union)} third-party packages with the same features)."
    return failures, summary


def write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def self_test() -> int:
    edge = f"\n[target.'{EDGE_CFG}'.dev-dependencies]\n{HACK} = {{ path = \"../{HACK}\" }}\n"
    root_manifest = (
        '[workspace]\nmembers = ["crates/*", "tools/t"]\n\n[workspace.dependencies]\n'
        'serde = { version = "1", features = ["derive"] }\ntokio = { version = "1", default-features = false }\n'
    )
    a = '[package]\nname = "a"\nversion = "0.1.0"\n\n[dependencies]\nserde = { workspace = true }\nb = { path = "../b" }\n\n[dev-dependencies]\ntokio = { workspace = true, features = ["rt"] }\n'
    b = '[package]\nname = "b"\nversion = "0.1.0"\n\n[dependencies]\nlibc = "0.2"\n\n[build-dependencies]\nsha2 = "0.10"\n'
    tool = '[package]\nname = "t"\nversion = "0.1.0"\n\n[dependencies]\nserde = { workspace = true }\n'
    hack = (
        f'[package]\nname = "{HACK}"\nversion = "0.1.0"\n\n[dependencies]\nlibc = "0.2"\nserde = {{ workspace = true }}\n'
        'tokio = { workspace = true, features = ["rt"] }\n\n[build-dependencies]\nsha2 = "0.10"\n'
    )
    inherited = "serde = { workspace = true }"
    clean = {"Cargo.toml": root_manifest, "crates/a/Cargo.toml": a + edge, "crates/b/Cargo.toml": b + edge, "tools/t/Cargo.toml": tool, f"crates/{HACK}/Cargo.toml": hack}
    cases: list[tuple[str, dict[str, str], int]] = [
        ("clean workspace", {}, 0),
        ("a member asks for a feature the table lacks", {"crates/b/Cargo.toml": b.replace('libc = "0.2"', 'libc = { version = "0.2", features = ["extra_traits"] }') + edge}, 1),
        ("a member declares a crate the table lacks", {"crates/b/Cargo.toml": b.replace('libc = "0.2"', 'libc = "0.2"\nurl = "2"') + edge}, 1),
        ("the table holds a line no member declares", {f"crates/{HACK}/Cargo.toml": hack.replace('libc = "0.2"', 'libc = "0.2"\nurl = "2"')}, 1),
        ("the table holds a feature no member asks for", {f"crates/{HACK}/Cargo.toml": hack.replace('["rt"]', '["rt", "fs"]')}, 1),
        ("the table turns default features on where no member does", {f"crates/{HACK}/Cargo.toml": hack.replace('["rt"]', '["default", "rt"]')}, 1),
        ("a feature a member feature turns on", {"crates/b/Cargo.toml": b + '\n[features]\nwide = ["libc/extra_traits"]\n' + edge}, 1),
        ("an optional dependency counts as on", {"crates/b/Cargo.toml": b.replace('libc = "0.2"', 'libc = "0.2"\nurl = { version = "2", optional = true }') + edge}, 1),
        ("a target table line the general table lacks", {"crates/b/Cargo.toml": b + "\n[target.'cfg(unix)'.dependencies]\nnix = \"0.30\"\n" + edge}, 1),
        ("a target table line the general table already has", {"crates/b/Cargo.toml": b + "\n[target.'cfg(unix)'.dependencies]\nlibc = \"0.2\"\n" + edge}, 0),
        ("a member without the edge", {"crates/b/Cargo.toml": b}, 1),
        ("the edge as a plain dev-dependency", {"crates/b/Cargo.toml": b + f'\n[dev-dependencies]\n{HACK} = {{ path = "../{HACK}" }}\n'}, 1),
        ("the edge on a member outside crates/", {"tools/t/Cargo.toml": tool + edge.replace("../", "../../crates/")}, 1),
        ("a crate named without the workspace table", {f"crates/{HACK}/Cargo.toml": hack.replace(inherited, 'serde = { version = "1", features = ["derive"] }')}, 1),
        (
            "a workspace crate inherited from the workspace table",
            {"Cargo.toml": root_manifest + 'b = { path = "crates/b" }\n', "crates/a/Cargo.toml": a.replace('b = { path = "../b" }', "b = { workspace = true }") + edge},
            0,
        ),
        ("a git dependency the table lacks", {"crates/b/Cargo.toml": b.replace('libc = "0.2"', 'libc = "0.2"\nfoo = { git = "https://example.invalid/foo", rev = "abc" }') + edge}, 1),
        ("one key at two incompatible versions", {"tools/t/Cargo.toml": tool + 'libc = "0.1"\n'}, 1),
        ("one key at two spellings of one version", {"tools/t/Cargo.toml": tool + 'libc = "0.2.150"\n'}, 0),
        ("a version requirement that is no single range", {"tools/t/Cargo.toml": tool + 'libc = ">=0.2, <0.4"\n'}, 0),
        ("one key for two packages", {"tools/t/Cargo.toml": tool + 'libc = { package = "libc-next", version = "0.2" }\n'}, 1),
        (
            "a member turns default features on over the workspace entry",
            {"crates/a/Cargo.toml": a.replace('tokio = { workspace = true, features = ["rt"] }', 'tokio = { workspace = true, default-features = true, features = ["rt"] }') + edge},
            1,
        ),
        (
            "a member feature turns a dependency's default feature on, and the printed line satisfies",
            {
                "crates/a/Cargo.toml": a + '\n[features]\nwide = ["tokio/default"]\n' + edge,
                f"crates/{HACK}/Cargo.toml": hack.replace('features = ["rt"]', 'features = ["default", "rt"]'),
            },
            0,
        ),
        (
            "the table follows inline lines where no member inherits",
            {
                "crates/a/Cargo.toml": a.replace(inherited, 'serde = "1"') + edge,
                "tools/t/Cargo.toml": tool.replace(inherited, 'serde = "1"'),
                f"crates/{HACK}/Cargo.toml": hack.replace(inherited, 'serde = "1"'),
            },
            0,
        ),
        ("an optional table line", {f"crates/{HACK}/Cargo.toml": hack.replace('libc = "0.2"', 'libc = { version = "0.2", optional = true }')}, 1),
        ("a workspace crate in the table", {f"crates/{HACK}/Cargo.toml": hack.replace('libc = "0.2"', 'libc = "0.2"\nb = { path = "../b" }')}, 1),
        (
            "a second dependency on the crate under another key",
            {"crates/b/Cargo.toml": b.replace('libc = "0.2"', f'libc = "0.2"\nunion = {{ package = "{HACK}", path = "../{HACK}" }}') + edge},
            1,
        ),
        (
            "a second dependency on the crate through the workspace table",
            {
                "Cargo.toml": root_manifest + f'union = {{ package = "{HACK}", path = "crates/{HACK}" }}\n',
                "crates/b/Cargo.toml": b.replace('libc = "0.2"', 'libc = "0.2"\nunion = { workspace = true }') + edge,
            },
            1,
        ),
    ]
    for label, files, expected in cases:
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            for relative, text in {**clean, **files}.items():
                write(root / relative, text)
            failures, _ = check(root)
            if len(failures) != expected:
                print(f"self-test FAILED: {label}: expected {expected} failure(s), got {failures}", file=sys.stderr)
                return 1
    if unknown(["--resolved"]) != ["--resolved"] or unknown(["--resolve"]) or unknown([]):
        print("self-test FAILED: an unknown argument is not told from a mode", file=sys.stderr)
        return 1
    print(f"check-workspace-hack self-test OK ({len(cases)} cases).")
    return 0


def unknown(argv: list[str]) -> list[str]:
    """The arguments that are no mode, and every argument after a first one."""
    return [argument for position, argument in enumerate(argv) if argument not in MODES or position]


def main(argv: list[str]) -> int:
    if unknown(argv):
        print(f"usage: check-workspace-hack.py [{' | '.join(MODES)}]; not understood: {' '.join(unknown(argv))}", file=sys.stderr)
        return 2
    if "--self-test" in argv:
        return self_test()
    failures, summary = resolve(REPO_ROOT) if "--resolve" in argv else check(REPO_ROOT)
    if failures:
        print(f"crates/{HACK} does not give the test builds one dependency feature set:", file=sys.stderr)
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        return 1
    print(summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
