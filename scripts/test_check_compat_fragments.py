#!/usr/bin/env python3
"""Cases for scripts/check-compat-fragments.py (`--self-test` runs them)."""

from __future__ import annotations

import importlib.util
import sys
import unittest
from pathlib import Path

_SPEC = importlib.util.spec_from_file_location("check_compat_fragments", Path(__file__).with_name("check-compat-fragments.py"))
assert _SPEC is not None and _SPEC.loader is not None
lint = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = lint
_SPEC.loader.exec_module(lint)

TEST_FILE = "crates/x/tests/t.rs"
TEST_TEXT = "fn the_conformance_test() {}\n"
READ = {TEST_FILE: TEST_TEXT}.get


def row(name: str, surface="Http", status="Active", summary="s", test=f"{TEST_FILE}::the_conformance_test") -> str:
    return (f'    Capability {{ name: "{name}", surface: Surface::{surface}, status: Status::{status}, '
            f'summary: "{summary}", test: "{test}" }},\n')


def table(contract: str, *rows: str) -> str:
    """A registry source; plain names become active Http rows."""
    body = "".join(r if r.startswith("    ") else row(r) for r in rows)
    return f'pub const HTTP_API_CONTRACT: &str = "{contract}";\npub const CAPABILITIES: &[Capability] = &[\n{body}];\n'


def fragment(surface="http", contract="unchanged", caps="none:why") -> str:
    return f"- A change.\n<!-- compat: surface={surface} contract={contract} capabilities={caps} -->\n"


F = "changelog.d/x.breaking.md"


class Check(unittest.TestCase):
    def errors(self, base, head, fragments, **kw):
        kw.setdefault("read_file", READ)
        return lint.check(base, head, fragments, **kw)

    def has(self, errors, text):
        self.assertTrue(any(text in e for e in errors), errors)

    # -- the registry ----------------------------------------------------
    def test_parse_rows_reads_whole_literals(self):
        rows, problems = lint.parse_rows(table("0.18", row("a.b", "Cli", "Retired", "has } brace and name: \\\"x\\\"")))
        self.assertEqual(problems, [])
        self.assertEqual(rows["a.b"]["surface"], "cli")
        self.assertFalse(rows["a.b"]["active"])
        self.assertEqual(list(rows), ["a.b"])  # the `name:` inside the summary is not a row

    def test_parse_table_active_names_and_contract(self):
        self.assertEqual(lint.parse_table(table("0.18", "a.b", row("c.d", status="Retired"))), (frozenset({"a.b"}), "0.18"))
        self.assertEqual(lint.parse_table(None), (frozenset(), None))

    def test_incomplete_row_is_a_problem(self):
        _, problems = lint.parse_rows('pub const CAPABILITIES: &[Capability] = &[ Capability { name: "a.b", surface: Surface::Http }, ];')
        self.has(problems, "lacks status, summary, test")

    def test_unsorted_and_bad_names(self):
        self.has(self.errors(None, table("0.18", "b.b", "a.a"), {}), "not sorted")
        self.has(self.errors(None, table("0.18", "Bad.name"), {}), "not dotted lowercase")
        self.has(self.errors(None, table("0.18", "_x.y"), {}), "not dotted lowercase")
        self.has(self.errors(None, table("0.18", "1x.y"), {}), "not dotted lowercase")

    def test_active_row_needs_an_existing_test(self):
        self.has(self.errors(None, table("0.18", row("a.b", test="nope")), {}), "needs `test:")
        self.has(self.errors(None, table("0.18", row("a.b", test="crates/x/missing.rs::f")), {}), "does not exist")
        self.has(self.errors(None, table("0.18", row("a.b", test=f"{TEST_FILE}::absent")), {}), "has no `fn absent`")
        self.assertEqual(self.errors(table("0.18"), table("0.18", row("a.b", status="Retired", test="")), {}), [])

    def test_a_promise_never_changes(self):
        base = table("0.18", row("a.b", summary="one"))
        self.has(self.errors(base, table("0.18", row("a.b", summary="two")), {F: fragment()}), "changed its promise")
        self.has(self.errors(base, table("0.18", row("a.b", surface="Cli")), {F: fragment()}), "changed surface")

    def test_a_row_is_never_deleted(self):
        base = table("0.18", "a.b")
        self.has(self.errors(base, table("0.18"), {F: fragment(caps="-a.b")}), "was deleted")

    def test_retire_and_restore(self):
        active, retired = table("0.18", "a.b"), table("0.18", row("a.b", status="Retired"))
        self.assertEqual(self.errors(active, retired, {F: fragment(caps="-a.b")}), [])
        self.assertEqual(self.errors(retired, active, {F: fragment(caps="+a.b")}), [])  # the identical promise
        reworded = table("0.18", row("a.b", summary="different"))
        self.has(self.errors(retired, reworded, {F: fragment(caps="+a.b")}), "changed its promise")

    def test_a_new_retired_row_changes_nothing(self):
        self.assertEqual(self.errors(table("0.18"), table("0.18", row("a.b", status="Retired")), {}), [])

    # -- trailers ---------------------------------------------------------
    def test_no_change_passes(self):
        self.assertEqual(self.errors(table("0.18", "a.b"), table("0.18", "a.b"), {}), [])
        self.assertEqual(self.errors(table("0.18", "a.b"), table("0.18", "a.b"), {F: fragment()}), [])

    def test_missing_trailer_on_breaking_and_changed(self):
        self.has(self.errors(None, None, {F: "- A change.\n"}), "exactly one")
        self.has(self.errors(None, None, {"changelog.d/y.changed.md": "- A change.\n"}), "exactly one")
        self.assertEqual(self.errors(None, None, {"changelog.d/y.fixed.md": "- A fix.\n"}), [])

    def test_optional_trailer_is_validated_when_present(self):
        self.has(self.errors(None, None, {"changelog.d/y.added.md": fragment(surface="web")}), "surface=")

    def test_malformed_trailer_fields(self):
        for bad in (fragment(surface="web"), fragment(contract="major"), fragment(caps="none"),
                    fragment(caps="none:"), fragment(caps="a.b"), fragment(caps="+Bad"), fragment(surface="http,http"),
                    fragment(surface="")):
            self.assertTrue(self.errors(None, None, {F: bad}), bad)

    def test_surface_list_accepted(self):
        for surface in (*lint.SURFACES, "http,cli,pg"):
            self.assertEqual(self.errors(table("0.18"), table("0.18"), {F: fragment(surface=surface)}), [])

    def test_none_only_with_unchanged_contract(self):
        self.has(self.errors(table("0.14"), table("0.18"), {F: fragment(contract="bump", caps="none:x")}, ), "only with contract=unchanged")

    def test_contract_move_names_http(self):
        self.has(self.errors(table("0.14"), table("0.18"), {F: fragment(surface="cli", contract="reset", caps="+a.b")}), "include http")

    def test_a_delta_must_match_the_registry_and_the_surface(self):
        base, head = table("0.18"), table("0.18", row("a.b", surface="Pg"))
        self.assertEqual(self.errors(base, head, {F: fragment(surface="pg", caps="+a.b")}), [])
        self.has(self.errors(base, head, {F: fragment(surface="http", caps="+a.b")}), "belongs to surface pg")
        self.has(self.errors(base, head, {F: fragment(surface="http,pg", caps="+x.y")}), "did not make that change")
        self.has(self.errors(base, head, {F: fragment(surface="pg")}), "no fragment declares it")
        self.has(self.errors(base, head, {}), "adds no fragment")

    def test_an_empty_delta_cannot_hide_a_table_change(self):
        self.has(self.errors(table("0.18"), table("0.18", "a.b"), {F: fragment(caps="none:whatever")}), "no fragment declares")

    # -- the diff, not the title -------------------------------------------
    def test_public_change_needs_a_decision_whatever_the_title_or_label(self):
        for path in ("openapi.json", lint.TABLE):
            self.has(self.errors(table("0.18"), table("0.18"), {}, changed_paths={path}), "records the decision")
        self.assertEqual(self.errors(table("0.18"), table("0.18"), {"changelog.d/y.added.md": fragment()},
                                     changed_paths={"openapi.json"}), [])
        self.assertEqual(self.errors(table("0.18"), table("0.18"), {}, changed_paths={"docs/x.md"}), [])

    # -- the contract -------------------------------------------------------
    def test_contract_moves_exactly_with_a_fragment(self):
        self.has(self.errors(table("0.18"), table("0.19"), {F: fragment()}), "no fragment says")
        self.has(self.errors(table("0.18"), table("0.18"), {F: fragment(contract="bump", caps="+a.b")}), "still")

    def test_reset_is_the_one_fixed_transition(self):
        head = table("0.18", "a.b")
        self.assertEqual(self.errors(table("0.14"), head, {F: fragment(contract="reset", caps="+a.b")}), [])
        self.assertEqual(self.errors(None, head, {F: fragment(contract="reset", caps="+a.b")},
                                     base_lib='pub const HTTP_API_CONTRACT: &str = "0.14";'), [])
        self.has(self.errors(table("0.17"), head, {F: fragment(contract="reset", caps="+a.b")}), "one fixed transition")
        self.has(self.errors(table("0.18", "a.b"), table("0.19", "a.b", "x.y"),
                             {F: fragment(contract="reset", caps="+x.y")}), "one fixed transition")

    def test_bump_must_rise_and_exceed_the_released_minor(self):
        base, head = table("0.18"), table("0.19", "a.b")
        ok = {F: fragment(contract="bump", caps="+a.b")}
        self.assertEqual(self.errors(base, head, ok, released={(0, 17), (0, 18)}), [])
        self.has(self.errors(base, head, ok, released={(0, 18), (0, 19)}), "already released")
        self.has(self.errors(table("0.19"), table("0.18", "a.b"), ok), "moves the contract up")

    def test_none_notices(self):
        self.assertEqual(len(lint.none_notices({F: fragment()})), 1)
        self.assertEqual(lint.none_notices({F: fragment(caps="+a.b")}), [])

    def test_released_override(self):
        self.assertEqual(lint.released_minors("0.17, 0.18"), {(0, 17), (0, 18)})


def run_all() -> int:
    suite = unittest.TestSuite(unittest.defaultTestLoader.loadTestsFromTestCase(Check))
    return 0 if unittest.TextTestRunner(verbosity=1).run(suite).wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(run_all())
