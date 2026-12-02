#!/usr/bin/env python3
"""Cases for scripts/check-compat-fragments.py (`--self-test` runs them)."""

from __future__ import annotations

import datetime
import importlib.util
import sys
import unittest
from pathlib import Path

_SPEC = importlib.util.spec_from_file_location("check_compat_fragments", Path(__file__).with_name("check-compat-fragments.py"))
assert _SPEC is not None and _SPEC.loader is not None
lint = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = lint
_SPEC.loader.exec_module(lint)


def row(name: str, summary="s") -> str:
    return f'    Requirement {{ name: "{name}", summary: "{summary}" }},\n'


def table(api: str, *rows: str, deprecated: str = "", gq: str = "2..2") -> str:
    """A table source: `api` is `MIN..MAX` (an envelope range), or a legacy `0.14`
    contract literal; plain names become requirement rows."""
    body = "".join(r if r.startswith("    ") else row(r) for r in rows)
    if ".." in api:
        low, high = api.split("..")
        head = (f"pub const API_MIN: u32 = {low};\npub const API_MAX: u32 = {high};\n"
                f"pub const API_DEPRECATED: &[u32] = &[{deprecated}];\n")
    else:
        head = f'pub const HTTP_API_CONTRACT: &str = "{api}";\n'
    glow, ghigh = gq.split("..")
    head += f"pub const GQ_MIN: u32 = {glow};\npub const GQ_MAX: u32 = {ghigh};\n"
    return f'{head}pub const REQUIREMENTS: &[Requirement] = &[\n{body}];\n'


def fragment(surface="http", api="unchanged", reqs="none:why") -> str:
    return f"- A change.\n<!-- compat: surface={surface} api={api} requirements={reqs} -->\n"


F = "changelog.d/x.breaking.md"


class Check(unittest.TestCase):
    def errors(self, base, head, fragments, **kw):
        return lint.check(base, head, fragments, **kw)

    def has(self, errors, text):
        self.assertTrue(any(text in e for e in errors), errors)

    # -- the table -------------------------------------------------------
    def test_parse_rows_reads_whole_literals(self):
        rows, problems = lint.parse_rows(table("1..1", row("a.b", 'has } brace and name: \\"x\\"')))
        self.assertEqual(problems, [])
        self.assertEqual(list(rows), ["a.b"])  # the `name:` inside the summary is not a row

    def test_parse_table_names_and_range(self):
        names, api = lint.parse_table(table("0..1", "a.b", "c.d", deprecated="0"))
        self.assertEqual((names, (api["min"], api["max"], api["deprecated"])), (frozenset({"a.b", "c.d"}), (0, 1, [0])))
        self.assertEqual(lint.parse_table(None), (frozenset(), None))

    def test_incomplete_row_is_a_problem(self):
        _, problems = lint.parse_rows('pub const REQUIREMENTS: &[Requirement] = &[ Requirement { name: "a.b" }, ];')
        self.has(problems, "lacks a summary")

    def test_unsorted_and_bad_names(self):
        self.has(self.errors(None, table("1..1", "b.b", "a.a"), {}), "not sorted")
        self.has(self.errors(None, table("1..1", "Bad.name"), {}), "not dotted lowercase")
        self.has(self.errors(None, table("1..1", "_x.y"), {}), "not dotted lowercase")
        self.has(self.errors(None, table("1..1", "1x.y"), {}), "not dotted lowercase")

    def test_a_name_never_changes_its_summary(self):
        base, head = table("1..1", row("a.b", "one")), table("1..1", row("a.b", "two"))
        self.has(self.errors(base, head, {F: fragment()}), "changed its summary")

    def test_a_released_name_is_never_reused(self):
        errors = self.errors(table("1..2", "c.d"), table("1..2", "a.b", "c.d"), {F: fragment(reqs="+a.b")},
                             released_names=frozenset({"a.b"}))
        self.has(errors, "never reused")

    def test_removing_a_name_is_an_envelope_bump(self):
        base, head = table("1..1", "a.b", "c.d"), table("1..1", "c.d")
        self.has(self.errors(base, head, {F: fragment(reqs="-a.b")}), "envelope bump")
        base, head = table("1..1", "a.b", "c.d"), table("1..2", "c.d")
        self.assertEqual(self.errors(base, head, {F: fragment(api="add", reqs="-a.b")}, released_api_max=1), [])

    # -- trailers --------------------------------------------------------
    def test_trailer_required_on_breaking_and_changed_only(self):
        self.has(self.errors(None, None, {"changelog.d/x.breaking.md": "- A change.\n"}), "needs exactly one")
        self.has(self.errors(None, None, {"changelog.d/x.changed.md": "- A change.\n"}), "needs exactly one")
        self.assertEqual(self.errors(None, None, {"changelog.d/x.fixed.md": "- A change.\n"}), [])
        self.has(self.errors(None, None, {"changelog.d/x.fixed.md": "- A.\n<!-- compat: surface=zzz api=unchanged requirements=none:r -->\n"}), "surface=")

    def test_old_field_names_are_refused_with_a_pointer(self):
        self.has(self.errors(None, None, {F: "- A.\n<!-- compat: surface=http contract=unchanged requirements=none:r -->\n"}),
                 "`contract=` is now `api=`")
        self.has(self.errors(None, None, {F: "- A.\n<!-- compat: surface=http api=unchanged capabilities=none:r -->\n"}),
                 "`capabilities=` is now `requirements=`")
        self.has(self.errors(None, None, {F: fragment(api="reset")}), "api='reset'")

    def test_trailer_fields_are_validated(self):
        self.has(self.errors(None, None, {F: fragment(api="bump")}), "api='bump'")
        self.has(self.errors(None, None, {F: fragment(surface="http,http")}), "distinct")
        self.has(self.errors(None, None, {F: fragment(reqs="none")}), "needs a reason")
        self.has(self.errors(None, None, {F: fragment(reqs="+Bad")}), "delta item")
        self.has(self.errors(None, None, {F: fragment(surface="cli", api="add", reqs="+a.b")}), "must include http")

    def test_requirement_delta_must_equal_the_table_diff(self):
        base, head = table("1..1"), table("1..1", "a.b")
        self.assertEqual(self.errors(base, head, {F: fragment(reqs="+a.b")}), [])
        self.has(self.errors(base, head, {F: fragment()}), "changed `+a.b` but no fragment declares it")
        self.has(self.errors(base, table("1..1"), {F: fragment(reqs="+x.y")}), "did not make that change")

    def test_a_table_change_with_no_fragment_fails_whatever_the_title(self):
        base, head = table("1..1"), table("1..1", "a.b")
        errors = self.errors(base, head, {}, changed_paths={lint.TABLE})
        self.has(errors, "adds or changes a changelog.d fragment")
        self.has(errors, "changed `+a.b`")

    def test_openapi_change_needs_a_fragment(self):
        self.has(self.errors(table("1..1"), table("1..1"), {}, changed_paths={"openapi.json"}), "openapi.json")
        fixed = {"changelog.d/y.fixed.md": fragment()}
        self.assertEqual(self.errors(table("1..1"), table("1..1"), fixed, changed_paths={"openapi.json"}), [])

    def test_a_wire_constant_change_needs_a_fragment(self):
        base = 'pub const API_VERSION_HEADER: &str = "omnigraph-api";\n'
        head = 'pub const API_VERSION_HEADER: &str = "omnigraph-v";\n'
        errors = self.errors(table("1..1"), table("1..1"), {}, base_lib=base, head_lib=head)
        self.has(errors, "envelope constants")

    def test_a_gq_range_move_names_gq(self):
        base, head = table("1..1"), table("1..1", gq="2..3")
        self.has(self.errors(base, head, {F: fragment()}), "surface names `gq`")
        self.assertEqual(self.errors(base, head, {F: fragment(surface="http,gq")}), [])

    # -- the envelope range ------------------------------------------------
    def test_the_first_move_is_an_ordinary_add(self):
        base, head = table("0.14"), table("0..1", deprecated="0")
        self.assertEqual(lint.api_kind(lint.parse_api(base), lint.parse_api(head)), ("add", None))
        self.assertEqual(self.errors(base, head, {F: fragment(api="add")}), [])
        self.has(self.errors(base, head, {F: fragment()}), "the envelope range moved (add)")

    def test_the_first_move_must_be_exact(self):
        for head in (table("1..1"), table("0..2", deprecated="0"), table("0..1")):
            kind, reason = lint.api_kind(lint.parse_api(table("0.14")), lint.parse_api(head))
            self.assertIsNone(kind)
            self.assertIn("first move", reason)

    def test_add_keeps_the_lower_versions_and_exceeds_released(self):
        base = table("0..1", deprecated="0")
        self.assertEqual(self.errors(base, table("0..2", deprecated="0"), {F: fragment(api="add")}, released_api_max=1), [])
        self.has(self.errors(base, table("0..2", deprecated="0"), {F: fragment(api="add")}, released_api_max=2),
                 "already released")
        kind, reason = lint.api_kind(lint.parse_api(base), lint.parse_api(table("1..2", deprecated="")))
        self.assertIn("separate changes", reason)

    def test_unchanged_range_rejects_a_move_claim(self):
        self.has(self.errors(table("0..1", deprecated="0"), table("0..1", deprecated="0"), {F: fragment(api="add")}),
                 "envelope range is unchanged")

    def test_range_never_moves_down(self):
        kind, reason = lint.api_kind(lint.parse_api(table("0..2")), lint.parse_api(table("0..1")))
        self.assertIsNone(kind)
        self.assertIn("only moves up", reason)

    def test_a_deprecated_version_stays_inside_the_range(self):
        kind, reason = lint.api_kind(None, lint.parse_api(table("1..2", deprecated="3")))
        self.assertIsNone(kind)
        self.assertIn("API_DEPRECATED", reason)

    def test_retire_needs_the_window(self):
        base = table("0..1", deprecated="0")
        head = table("1..1")
        now = datetime.datetime(2027, 3, 1, tzinfo=datetime.timezone.utc)
        released = {(0, 18), (0, 19), (0, 20)}
        listed_long_ago = lambda v: ((0, 18), datetime.datetime(2026, 12, 1, tzinfo=datetime.timezone.utc))  # noqa: E731
        listed_recently = lambda v: ((0, 19), datetime.datetime(2027, 2, 20, tzinfo=datetime.timezone.utc))  # noqa: E731
        frag = {F: fragment(api="retire")}
        self.assertEqual(self.errors(base, head, frag, released=released, listing=listed_long_ago, now=now), [])
        self.has(self.errors(base, head, frag, released=released, listing=listed_recently, now=now), "the window is")
        self.has(self.errors(base, head, frag, released=released, listing=lambda v: None, now=now), "never listed")
        self.has(self.errors(table("0..1"), head, frag, released=released, now=now), "without having been listed")

    def test_deprecating_a_version_needs_a_deprecation_fragment(self):
        base, head = table("0..1"), table("0..1", deprecated="0")
        self.has(self.errors(base, head, {F: fragment()}), "no `*.deprecated.md` fragment")
        both = {F: fragment(), "changelog.d/z.deprecated.md": "- Envelope 0 is deprecated.\n"}
        self.assertEqual(self.errors(base, head, both), [])

    def test_none_notices_name_each_claim(self):
        notes = lint.none_notices({F: fragment(reqs="none:ranking-order")})
        self.assertEqual(len(notes), 1)
        self.assertIn("ranking-order", notes[0])
        self.assertEqual(lint.none_notices({F: fragment(reqs="+a.b")}), [])

    def test_manifest_helpers(self):
        manifest = ('{"releases":[{"release":"0.18.0","channel":"stable","declared":true,"api":{"min":0,"max":1},'
                    '"requirements":["a.b"]},{"release":"0.17.1","channel":"stable","declared":false,"api":{"min":0,"max":0}}]}')
        self.assertEqual(lint.released_api_max_of(manifest), 1)
        self.assertEqual(lint.released_names_of(manifest), frozenset({"a.b"}))
        self.assertIsNone(lint.released_api_max_of(None))
        self.assertEqual(lint.released_names_of("not json"), frozenset())


def run_all() -> int:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(Check)
    return 0 if unittest.TextTestRunner(verbosity=1).run(suite).wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(run_all())
