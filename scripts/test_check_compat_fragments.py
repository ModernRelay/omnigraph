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


_CLASSIFY = importlib.util.spec_from_file_location("classify_openapi", Path(__file__).with_name("classify-openapi.py"))
assert _CLASSIFY is not None and _CLASSIFY.loader is not None
classify = importlib.util.module_from_spec(_CLASSIFY)
sys.modules[_CLASSIFY.name] = classify
_CLASSIFY.loader.exec_module(classify)


def table(contract: str, *names: str) -> str:
    rows = "".join(f'    Capability {{ name: "{n}", surface: Surface::Http, summary: "s" }},\n' for n in names)
    return f'pub const HTTP_API_CONTRACT: &str = "{contract}";\npub const CAPABILITIES: &[Capability] = &[\n{rows}];\n'


def fragment(surface="http", contract="unchanged", caps="none:why") -> str:
    return f"- A change.\n<!-- compat: surface={surface} contract={contract} capabilities={caps} -->\n"


F = "changelog.d/x.breaking.md"


class Check(unittest.TestCase):
    def errors(self, base, head, fragments):
        return lint.check(base, head, fragments)

    def test_parse_table(self):
        self.assertEqual(lint.parse_table(table("0.18", "a.b", "c.d")), (frozenset({"a.b", "c.d"}), "0.18"))
        self.assertEqual(lint.parse_table(None), (frozenset(), None))

    def test_no_change_passes(self):
        self.assertEqual(self.errors(table("0.18", "a.b"), table("0.18", "a.b"), {}), [])
        self.assertEqual(self.errors(table("0.18", "a.b"), table("0.18", "a.b"), {F: fragment()}), [])

    def test_missing_trailer(self):
        self.assertTrue(any("exactly one" in e for e in self.errors(None, None, {F: "- A change.\n"})))

    def test_malformed_trailer_fields(self):
        for bad in (fragment(surface="web"), fragment(contract="major"), fragment(caps="none"),
                    fragment(caps="none:"), fragment(caps="a.b"), fragment(caps="+Bad")):
            self.assertTrue(self.errors(None, None, {F: bad}), bad)

    def test_surfaces_all_accepted(self):
        for surface in lint.SURFACES:
            self.assertEqual(self.errors(table("0.18"), table("0.18"), {F: fragment(surface=surface)}), [])

    def test_added_capability_matches(self):
        errors = self.errors(table("0.18"), table("0.18", "a.b"), {F: fragment(caps="+a.b")})
        self.assertEqual(errors, [])

    def test_claim_the_table_did_not_make(self):
        errors = self.errors(table("0.18"), table("0.18"), {F: fragment(caps="+a.b")})
        self.assertTrue(any("claims `+a.b`" in e for e in errors))

    def test_table_change_nobody_declares(self):
        errors = self.errors(table("0.18", "a.b"), table("0.18", "a.b", "c.d"), {F: fragment()})
        self.assertTrue(any("`+c.d`" in e for e in errors))

    def test_table_change_without_any_fragment(self):
        errors = self.errors(table("0.18"), table("0.18", "a.b"), {})
        self.assertTrue(any("adds no breaking fragment" in e for e in errors))

    def test_removal_and_union_over_fragments(self):
        fragments = {F: fragment(caps="-a.b"), "changelog.d/y.breaking.md": fragment(caps="+c.d")}
        self.assertEqual(self.errors(table("0.18", "a.b"), table("0.18", "c.d"), fragments), [])

    def test_none_with_a_table_change_fails(self):
        self.assertTrue(self.errors(table("0.18"), table("0.18", "a.b"), {F: fragment(caps="none:x")}))

    def test_contract_moved_needs_a_fragment_saying_so(self):
        errors = self.errors(table("0.18"), table("0.19"), {F: fragment()})
        self.assertTrue(any("no fragment says" in e for e in errors))
        self.assertEqual(self.errors(table("0.18"), table("0.19"), {F: fragment(contract="bump")}), [])

    def test_fragment_says_moved_but_constant_did_not(self):
        errors = self.errors(table("0.18"), table("0.18"), {F: fragment(contract="bump")})
        self.assertTrue(any("still '0.18'" in e for e in errors))

    def test_reset_only_without_a_base_table(self):
        reset = {F: fragment(contract="reset", caps="+a.b")}
        self.assertEqual(self.errors(None, table("0.18", "a.b"), reset), [])
        errors = self.errors(table("0.14"), table("0.18", "a.b"), reset)
        self.assertTrue(any("one-time baseline" in e for e in errors))


class Classify(unittest.TestCase):
    ERR = {"id": "x", "level": 3, "operation": "GET", "path": "/a", "text": "removed"}
    ADD = {"id": "new-endpoint", "level": 1, "operation": "GET", "path": "/b", "text": "added"}

    def result(self, changes, base, head, base_table, head_table):
        return classify.classify(changes, base, head, base_table, head_table)

    def test_err_with_unmoved_contract_fails(self):
        self.assertFalse(self.result([self.ERR], "0.18", "0.18", table("0.18"), table("0.18"))[1])

    def test_err_with_moved_contract_passes(self):
        self.assertTrue(self.result([self.ERR], "0.18", "0.19", table("0.18"), table("0.19"))[1])

    def test_moved_without_err_fails_unless_reset(self):
        self.assertFalse(self.result([], "0.18", "0.19", table("0.18"), table("0.19"))[1])
        self.assertTrue(self.result([], "0.14", "0.18", None, table("0.18"))[1])

    def test_additive_with_empty_capability_diff_is_a_note(self):
        markdown, ok = self.result([self.ADD], "0.18", "0.18", table("0.18"), table("0.18"))
        self.assertTrue(ok)
        self.assertIn("empty capability diff", markdown)
        self.assertNotIn("empty capability diff", self.result([self.ADD], "0.18", "0.18", table("0.18"), table("0.18", "a.b"))[0])

    def test_contract_of_reads_the_legacy_constant(self):
        self.assertEqual(classify.contract_of(None, 'pub const HTTP_API_CONTRACT: &str = "0.14";'), "0.14")
        self.assertEqual(classify.contract_of(table("0.18"), None), "0.18")


def run_all() -> int:
    suite = unittest.TestSuite(unittest.defaultTestLoader.loadTestsFromTestCase(case) for case in (Check, Classify))
    return 0 if unittest.TextTestRunner(verbosity=1).run(suite).wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(run_all())
