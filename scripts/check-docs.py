#!/usr/bin/env python3
"""Validate OmniGraph documentation structure and local links."""

from __future__ import annotations

import datetime as dt
import hashlib
import html
import re
import subprocess
import sys
from pathlib import Path
from urllib.parse import unquote

from markdown_links import link_targets

ROOT = Path(__file__).resolve().parent.parent
RFC_DIR = ROOT / "docs" / "rfcs"
SKILL_DIR = ROOT / "skills" / "omnigraph"
SKILL_PATH = SKILL_DIR / "SKILL.md"

RFC_KEYS = (
    "rfc",
    "title",
    "track",
    "status",
    "implementation",
    "authors",
    "created",
    "updated",
    "discussion",
    "supersedes",
    "superseded_by",
    "blocked_on",
)
RFC_TRACKS = {"public", "maintainer"}
RFC_STATUSES = {"draft", "accepted", "rejected", "superseded"}
RFC_IMPLEMENTATION = {
    "not-started",
    "in-progress",
    "partial",
    "complete",
    "removed",
    "n/a",
}

# An architecture decision record is a row of the ADR index. The row carries
# the page's seal, the first 16 hex digits of the SHA-256 of its bytes, so a
# page cannot change without a visible change to the index.
ADR_ROW = re.compile(
    r"^\| \[(\d{4}-\d{2}-\d{2}|\d{4})\]\(([^)]+)\) \| (.*?) \| "
    r"(accepted|rejected|superseded) \| ([^|]+?) \| `([0-9a-f]{16})` \|$",
    re.MULTILINE,
)
ADR_NOTICE = "> **Decision record. Do not edit.**"
ADR_FIELDS = ("- **Proposed:** ", "- **Outcome:** ")
# Proposal appears only when the proposal was not adopted: an accepted
# decision has none, a rejected one has it, and a superseded one may have
# either, since it was adopted or not before something replaced it.
ADOPTED_SECTIONS = ("Context", "Decision", "Alternatives", "Consequences")
UNADOPTED_SECTIONS = ("Context", "Proposal", "Decision", "Alternatives", "Consequences")
ADR_SECTIONS = {
    "accepted": (ADOPTED_SECTIONS,),
    "rejected": (UNADOPTED_SECTIONS,),
    "superseded": (ADOPTED_SECTIONS, UNADOPTED_SECTIONS),
}
# A link into this repository's files on a branch, which moves. An ADR may
# link a file only at a commit (`blob/<sha>/...`), which does not.
MOVING_REPOSITORY_FILE = re.compile(
    r"(?:https?:)?//(?:(?:www\.)?github\.com/ModernRelay/omnigraph/(?:blob|tree|raw)"
    r"|raw\.githubusercontent\.com/ModernRelay/omnigraph)/(?![0-9a-f]{7,40}(?:[/?#]|$))[^/?#\s)]+",
    re.IGNORECASE,
)

# Leftover merge-conflict markers at line start. git always labels them; the
# `\s|$` arm also catches hand-mangled label-less leftovers. A lone `=======`
# is excluded (legal setext heading underline). CI's diff-scoped companion
# (the marker step in .github/workflows/ci.yml) uses `git diff --check`. A
# doc quoting a conflict block indents the markers one space; no exemption.
CONFLICT_MARKER = re.compile(r"^(?:<{7,}|>{7,}|\|{7,})(?:\s|$)")

USER_FORBIDDEN = {
    r"\b__manifest\b": "internal table names belong in developer docs",
    r"\bManifestCoordinator\b": "code symbols belong in developer docs",
    r"\bSidecarKind\b": "code symbols belong in developer docs",
    r"\bprotocol_v\d+\b": "recovery protocol versions belong in developer docs",
    r"\brecovery-v\d+\b": "recovery protocol versions belong in developer docs",
    r"\bReserveFragments\b": "substrate operations belong in developer docs",
    r"\b(?:RFC|ADR)[- ]0\d{3}\b": "project design history belongs in RFCs and ADRs, not user docs",
    r"\bPhase \d+[A-Z]?\b": "implementation phases do not belong in user docs",
}


def tracked_markdown() -> list[Path]:
    result = subprocess.run(
        ["git", "ls-files", "-co", "--exclude-standard", "--", "*.md"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    return sorted(
        {
            ROOT / line
            for line in result.stdout.splitlines()
            if line and (ROOT / line).is_file() and not line.startswith("vendor/lance/")
        }
    )


def strip_fenced_code(text: str) -> str:
    lines: list[str] = []
    fence: str | None = None
    for line in text.splitlines():
        match = re.match(r"^\s*(```+|~~~+)", line)
        if match:
            marker = match.group(1)[0]
            if fence is None:
                fence = marker
            elif marker == fence:
                fence = None
            lines.append("")
        elif fence is None:
            lines.append(line)
        else:
            lines.append("")
    return "\n".join(lines)


def local_link_targets(text: str) -> list[tuple[int, str]]:
    return link_targets(text)


def markdown_destination(raw: str) -> str:
    target = raw
    if target.startswith("<") and ">" in target:
        target = target[1 : target.index(">")]
    else:
        # Drop an optional Markdown title after the destination.
        target = re.split(r"\s+[\"']", target, maxsplit=1)[0]
    return unquote(target)


def normalize_link(raw: str) -> str | None:
    target = markdown_destination(raw).split("#", 1)[0].split("?", 1)[0]
    if not target:
        return None
    if "NNNN" in target or "<" in target or ">" in target:
        return None
    if target.startswith("//") or re.match(r"^[A-Za-z][A-Za-z0-9+.-]*:", target):
        return None
    return target


def heading_anchors(path: Path) -> set[str]:
    return heading_anchors_text(path.read_text(encoding="utf-8"))


def heading_anchors_text(text: str) -> set[str]:
    anchors: set[str] = set()
    counts: dict[str, int] = {}
    for line in text.splitlines():
        match = re.match(r"^#{1,6}\s+(.+?)\s*#*\s*$", line)
        if not match:
            continue
        heading = re.sub(r"\[([^]]+)\]\([^)]+\)", r"\1", match.group(1))
        heading = re.sub(r"<[^>]+>", "", heading)
        heading = re.sub(r"[`*_~]", "", heading)
        heading = html.unescape(heading).lower().strip()
        heading = re.sub(r"[^\w\- ]", "", heading)
        heading = re.sub(r"\s", "-", heading)
        duplicate = counts.get(heading, 0)
        counts[heading] = duplicate + 1
        anchors.add(heading if duplicate == 0 else f"{heading}-{duplicate}")
    for match in re.finditer(r"<(?:a|span)\s+(?:id|name)=[\"']([^\"']+)[\"']", text):
        anchors.add(match.group(1).lower())
    return anchors


OWN_RFC_URL = re.compile(
    r"(?:https?:)?//(?:www\.github|github|raw\.githubusercontent)\.com"
    r"/ModernRelay/omnigraph/[^?#]*\bdocs/(?:rfcs|adr)(?:[/?#]|$)",
    re.IGNORECASE,
)


def names_own_rfc(source: Path, destination: str) -> bool:
    """True when a link names an RFC or an ADR, which user pages never cite."""
    if OWN_RFC_URL.match(destination):
        return True
    path = (source.parent / re.split(r"[?#]", destination, maxsplit=1)[0]).resolve()
    return any(path.is_relative_to(ROOT / "docs" / kind) for kind in ("rfcs", "adr"))


def check_links(files: list[Path], errors: list[str]) -> None:
    anchor_cache: dict[Path, set[str]] = {}
    for source in files:
        text = source.read_text(encoding="utf-8")
        user_page = source.is_relative_to(ROOT / "docs" / "user")
        for line, raw in local_link_targets(text):
            destination = markdown_destination(raw)
            if user_page and names_own_rfc(source, destination):
                errors.append(
                    f"{source.relative_to(ROOT)}:{line}: user pages must not link to RFCs or ADRs: {raw}"
                )
                continue
            if "NNNN" in destination or "<" in destination or ">" in destination:
                continue
            if destination.startswith("//") or re.match(
                r"^[A-Za-z][A-Za-z0-9+.-]*:", destination
            ):
                continue
            path_part, separator, fragment = destination.partition("#")
            target = normalize_link(raw)
            if target is not None and target.startswith("/"):
                errors.append(
                    f"{source.relative_to(ROOT)}:{line}: local documentation links must be relative: {raw}"
                )
                continue
            resolved = source.resolve() if target is None else (source.parent / target).resolve()
            try:
                resolved.relative_to(ROOT)
            except ValueError:
                errors.append(
                    f"{source.relative_to(ROOT)}:{line}: local link escapes the repository: {raw}"
                )
                continue
            if not resolved.exists():
                errors.append(
                    f"{source.relative_to(ROOT)}:{line}: broken local link: {raw}"
                )
                continue
            if separator and fragment and resolved.suffix.lower() == ".md":
                anchors = anchor_cache.setdefault(resolved, heading_anchors(resolved))
                if fragment.lower() not in anchors:
                    errors.append(
                        f"{source.relative_to(ROOT)}:{line}: broken heading anchor '#{fragment}' in {resolved.relative_to(ROOT)}"
                    )


def frontmatter(text: str, path: Path, errors: list[str]) -> tuple[dict[str, str], str]:
    if not text.startswith("---\n"):
        errors.append(f"{path.relative_to(ROOT)}: RFC must start with YAML frontmatter")
        return {}, text
    end = text.find("\n---\n", 4)
    if end < 0:
        errors.append(f"{path.relative_to(ROOT)}: RFC frontmatter has no closing ---")
        return {}, text
    block = text[4:end]
    values: dict[str, str] = {}
    order: list[str] = []
    for line in block.splitlines():
        match = re.match(r"^([a-z_]+):(?:\s*(.*))?$", line)
        if match:
            key, value = match.group(1), (match.group(2) or "").strip()
            values[key] = value
            order.append(key)
    missing = [key for key in RFC_KEYS if key not in values]
    if missing:
        errors.append(
            f"{path.relative_to(ROOT)}: missing RFC metadata: {', '.join(missing)}"
        )
    known_order = [key for key in order if key in RFC_KEYS]
    expected_order = [key for key in RFC_KEYS if key in known_order]
    if known_order != expected_order:
        errors.append(
            f"{path.relative_to(ROOT)}: RFC metadata keys are not in template order"
        )
    extra = [key for key in order if key not in RFC_KEYS]
    if extra:
        errors.append(
            f"{path.relative_to(ROOT)}: unsupported RFC metadata: {', '.join(extra)}"
        )
    return values, text[end + 5 :]


def scalar(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
        return value[1:-1]
    return value


def list_ids(value: str) -> list[str]:
    return re.findall(r"[\"']([0-9a-z-]+)[\"']", value)


RFC_FILENAME = re.compile(r"(\d{4}-\d{2}-\d{2}|\d{4})-([a-z0-9]+(?:-[a-z0-9]+)*)\.md")
# The numbered namespace closed on 2026-09-15 with these numbers allocated
# (files on main) or reserved (PRs open at closure: 0047, 0048, 0050, 0056,
# 0059, 0060, and 0067/0068 by PR #725). The set is final; every other
# number was never allocated.
NUMBERED_RFCS = frozenset(
    f"{number:04d}"
    for number in (*range(1, 14), 15, 18, 19, *range(22, 69))
)


def rfc_id_of(path: Path, errors: list[str], kind: str = "RFC") -> tuple[str, str] | None:
    """Return (id, prefix) for an RFC or ADR filename, or None after recording the error.

    Numbered ids (0001 to 0068) keep the number; dated ids use the whole stem,
    so the date prefix alone never has to be unique. An ADR keeps the id of the
    RFC it records.
    """
    name = RFC_FILENAME.fullmatch(path.name)
    if not name:
        errors.append(
            f"{path.relative_to(ROOT)}: {kind} filename must be YYYY-MM-DD-kebab-title.md"
        )
        return None
    prefix = name.group(1)
    if len(prefix) == 4:
        if prefix not in NUMBERED_RFCS:
            errors.append(
                f"{path.relative_to(ROOT)}: numbered RFC namespace is closed and "
                f"{prefix} was never allocated; use YYYY-MM-DD-kebab-title.md"
            )
            return None
        return prefix, prefix
    if not valid_date(prefix):
        errors.append(f"{path.relative_to(ROOT)}: {kind} filename date is not a real date")
        return None
    return path.stem, prefix


def valid_date(value: str) -> bool:
    try:
        dt.date.fromisoformat(scalar(value))
    except ValueError:
        return False
    return True


def check_adr(path: Path, number: str, row: tuple[str, ...], errors: list[str]) -> None:
    label, title, status, implementation, seal = row
    relative = path.relative_to(ROOT)
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest()[:16] != seal:
        errors.append(
            f"{relative}: an ADR was changed. Restore it: a new decision is a new RFC"
        )
    text = data.decode("utf-8")
    numbered = len(number) == 4
    heading = f"# ADR {number}: " if numbered else "# ADR: "
    first = text.split("\n", 1)[0]
    if not first.startswith(heading) or re.sub(
        r"[`*_]", "", first[len(heading) :]
    ).strip() != re.sub(r"[`*_]", "", title).strip():
        errors.append(f"{relative}: an ADR must start with '{heading}' and its index title")
    if label != (number if numbered else number[:10]):
        errors.append(f"{relative}: index label {label!r} disagrees with the filename")
    if implementation.strip() not in RFC_IMPLEMENTATION:
        errors.append(f"{relative}: invalid implementation state {implementation!r}")
    if ADR_NOTICE not in text:
        errors.append(f"{relative}: an ADR must carry '{ADR_NOTICE}'")
    clean = strip_fenced_code(text)
    preamble = clean.split("\n## ", 1)[0]
    for field in ADR_FIELDS:
        if not re.search(rf"^{re.escape(field)}\S", preamble, re.MULTILINE):
            errors.append(f"{relative}: an ADR must open with a filled '{field.strip()}' line")
    parts = re.split(r"^## (.+?)\s*$", clean, flags=re.MULTILINE)
    sections = tuple(parts[1::2])
    shapes = ADR_SECTIONS[status]
    if sections not in shapes:
        expected = " or ".join(" / ".join(shape) for shape in shapes)
        errors.append(
            f"{relative}: a {status} ADR has sections "
            f"{' / '.join(sections) or 'missing'}; expected {expected}"
        )
    for name, body in zip(parts[1::2], parts[2::2]):
        if not any(line.strip() and not line.lstrip().startswith("#") for line in body.splitlines()):
            errors.append(f"{relative}: ADR section '{name}' is empty")
    for line, raw in local_link_targets(clean):
        if normalize_link(raw) is not None:
            errors.append(
                f"{relative}:{line}: an ADR must not link to a repository file, "
                f"which can move while the page cannot: {raw}"
            )
    for match in MOVING_REPOSITORY_FILE.finditer(clean):
        line = clean.count("\n", 0, match.start()) + 1
        errors.append(
            f"{relative}:{line}: an ADR must not link to a repository file on a branch, "
            f"which moves; link it at a commit: {match.group(0)}"
        )


def check_adrs(errors: list[str]) -> dict[str, Path]:
    """Check every ADR against its index row; return the ADRs by id."""
    adr_dir = ROOT / "docs" / "adr"
    readme = adr_dir / "README.md"
    index = readme.read_text(encoding="utf-8") if readme.exists() else ""
    rows: dict[str, tuple[str, ...]] = {}
    for match in ADR_ROW.finditer(index):
        label, filename, title, status, implementation, seal = match.groups()
        if filename in rows:
            errors.append(f"docs/adr/README.md: duplicate index row for {filename}")
        rows[filename] = (label, title, status, implementation, seal)
    seen: dict[str, Path] = {}
    for path in sorted(adr_dir.glob("*.md")):
        if path.name == "README.md":
            continue
        identity = rfc_id_of(path, errors, "ADR")
        if identity is None:
            continue
        number = identity[0]
        if number in seen:
            errors.append(
                f"{path.relative_to(ROOT)}: duplicate ADR {number}; also "
                f"{seen[number].relative_to(ROOT)}"
            )
        seen.setdefault(number, path)
        row = rows.pop(path.name, None)
        if row is None:
            errors.append(f"{path.relative_to(ROOT)}: ADR is missing from docs/adr/README.md")
            continue
        check_adr(path, number, row, errors)
    for filename in rows:
        errors.append(f"docs/adr/README.md: index references missing ADR {filename}")
    return seen


def check_adr_citations(files: list[Path], adrs: dict[str, Path], errors: list[str]) -> None:
    """A decision that has its ADR is cited as `ADR NNNN`, not by its old RFC name.

    ADRs themselves are exempt: a page is sealed, and its citations were right
    when it was written. So are release notes, published or pending, and
    internal notes.
    """
    numbered = {number for number in adrs if len(number) == 4}
    for path in files:
        relative = path.relative_to(ROOT)
        if relative.parts[:1] == ("changelog.d",) or relative.parts[:2] in {
            ("docs", "adr"),
            ("docs", "releases"),
            ("docs", "internal"),
        }:
            continue
        text = strip_fenced_code(path.read_text(encoding="utf-8"))
        for match in re.finditer(r"\bRFCs?\s+(\d{4})\b", text):
            if match.group(1) in numbered:
                line = text.count("\n", 0, match.start()) + 1
                errors.append(
                    f"{relative}:{line}: RFC {match.group(1)} is decided; cite it as ADR {match.group(1)}"
                )


def check_rfcs(errors: list[str], adrs: dict[str, Path]) -> None:
    readme = RFC_DIR / "README.md"
    registry = readme.read_text(encoding="utf-8") if readme.exists() else ""
    seen: dict[str, Path] = {}
    records: dict[str, tuple[str, str, str, str]] = {}
    references: list[tuple[Path, str, str]] = []

    for path in sorted(RFC_DIR.glob("*.md")):
        if path.name in {"README.md", "0000-template.md"}:
            continue
        identity = rfc_id_of(path, errors)
        if identity is None:
            continue
        number, prefix = identity
        numbered = number == prefix
        if number in seen:
            errors.append(
                f"{path.relative_to(ROOT)}: duplicate RFC {number}; also {seen[number].relative_to(ROOT)}"
            )
        seen[number] = path
        if number in adrs:
            errors.append(
                f"{path.relative_to(ROOT)}: RFC {number} has its ADR; delete the RFC"
            )

        text = path.read_text(encoding="utf-8")
        values, body = frontmatter(text, path, errors)
        metadata_number = scalar(values.get("rfc", ""))
        if metadata_number != number:
            errors.append(
                f"{path.relative_to(ROOT)}: filename RFC {number} != frontmatter {metadata_number!r}"
            )
        if not numbered and scalar(values.get("created", "")) != prefix:
            errors.append(
                f"{path.relative_to(ROOT)}: filename date {prefix} != frontmatter created"
            )
        title = scalar(values.get("title", ""))
        heading = re.search(r"^# RFC(?: (\d{4}))?: (.+)$", body, re.MULTILINE)
        expected_heading = f"# RFC {number}: Title" if numbered else "# RFC: Title"
        if not heading:
            errors.append(
                f"{path.relative_to(ROOT)}: first H1 must use '{expected_heading}'"
            )
        else:
            heading_number = number if numbered else None
            heading_title = re.sub(r"[`*_]", "", heading.group(2)).strip()
            metadata_title = re.sub(r"[`*_]", "", title).strip()
            if heading.group(1) != heading_number or heading_title != metadata_title:
                errors.append(
                    f"{path.relative_to(ROOT)}: H1 must match frontmatter id and title"
                )

        track = scalar(values.get("track", ""))
        status = scalar(values.get("status", ""))
        implementation = scalar(values.get("implementation", ""))
        if track not in RFC_TRACKS:
            errors.append(f"{path.relative_to(ROOT)}: invalid RFC track {track!r}")
        if status not in RFC_STATUSES:
            errors.append(f"{path.relative_to(ROOT)}: invalid RFC status {status!r}")
        if implementation not in RFC_IMPLEMENTATION:
            errors.append(
                f"{path.relative_to(ROOT)}: invalid implementation state {implementation!r}"
            )
        records[number] = (title, track, status, implementation)
        if status == "superseded" and values.get("superseded_by", "") == "[]":
            errors.append(
                f"{path.relative_to(ROOT)}: superseded RFC must name superseded_by"
            )
        if status == "draft" and implementation == "complete":
            errors.append(
                f"{path.relative_to(ROOT)}: completed implementation cannot remain draft"
            )
        for key in ("created", "updated"):
            if key in values and not valid_date(values[key]):
                errors.append(
                    f"{path.relative_to(ROOT)}: {key} must be an ISO date"
                )
        if values.get("authors", None) != "":
            errors.append(
                f"{path.relative_to(ROOT)}: authors must use the template's YAML list form"
            )
        for key in ("supersedes", "superseded_by"):
            for target in list_ids(values.get(key, "")):
                references.append((path, key, target))

        if f"]({path.name})" not in registry:
            errors.append(
                f"{path.relative_to(ROOT)}: RFC is missing from docs/rfcs/README.md registry"
            )

    for path, key, target in references:
        if target not in seen and target not in adrs:
            errors.append(
                f"{path.relative_to(ROOT)}: {key} references missing RFC {target}"
            )

    registry_rows: dict[str, tuple[str, str, str, str, str]] = {}
    row_pattern = re.compile(
        r"^\| \[(\d{4}-\d{2}-\d{2}|\d{4})\]\(([^)]+)\) \| (.*?) \| "
        r"(public|maintainer) \| (draft|accepted|rejected|superseded) \| "
        r"([^|]+?) \|$",
        re.MULTILINE,
    )
    for match in row_pattern.finditer(registry):
        label, filename, title, track, status, implementation = match.groups()
        if filename in registry_rows:
            errors.append(f"docs/rfcs/README.md: duplicate registry row for {filename}")
            continue
        registry_rows[filename] = (
            label,
            re.sub(r"[`*_]", "", title).strip(),
            track,
            status,
            implementation.strip(),
        )
    for number, path in seen.items():
        row = registry_rows.pop(path.name, None)
        if row is None:
            errors.append(f"docs/rfcs/README.md: registry row missing RFC {number}")
            continue
        label, title, track, status, implementation = row
        expected_title, expected_track, expected_status, expected_implementation = records[number]
        expected_title = re.sub(r"[`*_]", "", expected_title).strip()
        expected_label = number if len(number) == 4 else number[:10]
        if label != expected_label or (
            title,
            track,
            status,
            implementation,
        ) != (
            expected_title,
            expected_track,
            expected_status,
            expected_implementation,
        ):
            errors.append(
                f"docs/rfcs/README.md: registry row for RFC {number} disagrees with its file"
            )
    for filename in registry_rows:
        errors.append(f"docs/rfcs/README.md: registry references missing RFC {filename}")


def check_locations(files: list[Path], errors: list[str]) -> None:
    for path in files:
        relative = path.relative_to(ROOT)
        name = path.name.lower()
        if ".pre-merge-draft." in name:
            errors.append(f"{relative}: duplicate RFC draft snapshots are not allowed")
        if re.search(r"(?:^|[-_])rfc[-_]?\d", name) and path.parent != RFC_DIR:
            errors.append(f"{relative}: project RFCs must live directly in docs/rfcs/")
        if relative.parts and relative.parts[0] == "docs" and "internal" not in relative.parts:
            text = path.read_text(encoding="utf-8")
            if re.search(r"\b(?:RFC|ADR)-\d{1,4}\b", text) or re.search(
                r"\b(?:RFC|ADR) \d{1,3}\b", text
            ):
                errors.append(
                    f"{relative}: RFC and ADR references must use the four-digit 'RFC NNNN' or 'ADR NNNN' form"
                )


def check_conflict_markers(files: list[Path], errors: list[str]) -> None:
    for path in files:
        text = path.read_text(encoding="utf-8")
        for number, line in enumerate(text.splitlines(), start=1):
            if CONFLICT_MARKER.match(line):
                errors.append(
                    f"{path.relative_to(ROOT)}:{number}: committed merge-conflict marker"
                )


def check_user_boundary(files: list[Path], errors: list[str]) -> None:
    for path in files:
        try:
            relative = path.relative_to(ROOT / "docs" / "user")
        except ValueError:
            continue
        text = path.read_text(encoding="utf-8")
        if len(text.splitlines()) > 350 and "docs-check: allow-long-page" not in text:
            errors.append(
                f"docs/user/{relative}: authored user page exceeds 350 lines; consolidate or add a reviewed exemption"
            )
        clean = strip_fenced_code(text)
        for pattern, reason in USER_FORBIDDEN.items():
            match = re.search(pattern, clean)
            if match:
                line = clean.count("\n", 0, match.start()) + 1
                errors.append(f"docs/user/{relative}:{line}: {reason}")


def check_skill_version(errors: list[str]) -> None:
    if not SKILL_PATH.exists():
        errors.append("skills/omnigraph/SKILL.md: missing OmniGraph skill entrypoint")
        return

    text = SKILL_PATH.read_text(encoding="utf-8")
    if not text.startswith("---\n") or (end := text.find("\n---\n", 4)) < 0:
        errors.append("skills/omnigraph/SKILL.md: malformed YAML frontmatter")
        return
    metadata = re.search(
        r"(?ms)^metadata:\s*\n(?P<body>(?:^[ \t]+.*(?:\n|$))+)", text[4:end]
    )
    version = (
        re.search(r'(?m)^\s+version:\s*["\']?([^"\'\s]+)', metadata.group("body"))
        if metadata
        else None
    )
    if version is None:
        errors.append("skills/omnigraph/SKILL.md: metadata.version is required")
        return

    cli_manifest = ROOT / "crates" / "omnigraph-cli" / "Cargo.toml"
    cli_text = cli_manifest.read_text(encoding="utf-8")
    package = re.search(r"(?ms)^\[package\]\s*(.*?)(?=^\[|\Z)", cli_text)
    cli_version = (
        re.search(r'(?m)^version\s*=\s*["\']([^"\']+)["\']', package.group(1))
        if package
        else None
    )
    if cli_version is None:
        errors.append(f"{cli_manifest.relative_to(ROOT)}: package.version is required")
    elif version.group(1) != cli_version.group(1):
        errors.append(
            "skills/omnigraph/SKILL.md: metadata.version "
            f"{version.group(1)!r} != omnigraph-cli {cli_version.group(1)!r}"
        )

    # The CLI reports its HTTP contract beside the skill it exports, so the
    # skill's declared contract must be the one the binary speaks.
    api_types = ROOT / "crates" / "omnigraph-api-types" / "src" / "lib.rs"
    contract = re.search(
        r'(?m)^pub const HTTP_API_CONTRACT: &str = "([^"]+)";',
        api_types.read_text(encoding="utf-8"),
    )
    compatibility = re.search(r"(?m)^compatibility:\s*(.*)$", text[4:end])
    declared = (
        re.search(r"\bHTTP contract (\S+?)[.,;]?(?:\s|$)", compatibility.group(1))
        if compatibility
        else None
    )
    if contract is None:
        errors.append(f"{api_types.relative_to(ROOT)}: HTTP_API_CONTRACT is required")
    elif declared is None:
        errors.append(
            "skills/omnigraph/SKILL.md: compatibility must name the 'HTTP contract' it covers"
        )
    elif declared.group(1) != contract.group(1):
        errors.append(
            "skills/omnigraph/SKILL.md: compatibility names HTTP contract "
            f"{declared.group(1)!r} != omnigraph-api-types {contract.group(1)!r}"
        )


def main() -> int:
    from release_notes import check_working_notes

    errors: list[str] = []
    files = tracked_markdown()
    check_locations(files, errors)
    link_files = [
        path
        for path in files
        if path.is_relative_to(ROOT / "docs")
        or path.is_relative_to(SKILL_DIR)
        or path in {ROOT / "AGENTS.md", ROOT / "README.md"}
    ]
    check_links(link_files, errors)
    adrs = check_adrs(errors)
    check_rfcs(errors, adrs)
    check_adr_citations(files, adrs, errors)
    check_conflict_markers(files, errors)
    check_user_boundary(files, errors)
    check_skill_version(errors)
    check_working_notes(ROOT, errors)

    if errors:
        for error in errors:
            print(f"error: {error}", file=sys.stderr)
        print(f"\ndocumentation checks failed ({len(errors)} errors)", file=sys.stderr)
        return 1
    print(f"Documentation OK ({len(files)} Markdown files checked).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
