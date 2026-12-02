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

TEST_FILE = "crates/x/tests/t.rs"
TEST_TEXT = "fn the_conformance_test() {}\n"
READ = {TEST_FILE: TEST_TEXT}.get


def row(name: str, surface="Http", status="Active", summary="s", test=f"{TEST_FILE}::the_conformance_test") -> str:
    return (f'    Capability {{ name: "{name}", surface: Surface::{surface}, status: Status::{status}, '
            f'summary: "{summary}", test: "{test}" }},\n')


def table(api: str, *rows: str, deprecated: str = "") -> str:
    """A table source: `api` is `MIN..MAX` (an envelope range), or a legacy `0.14`
    contract literal; plain names become active Http rows."""
    body = "".join(r if r.startswith("    ") else row(r) for r in rows)
    if ".." in api:
        low, high = api.split("..")
        head = (f"pub const API_MIN: u32 = {low};\npub const API_MAX: u32 = {high};\n"
                f"pub const API_DEPRECATED: &[u32] = &[{deprecated}];\n")
    else:
        head = f'pub const HTTP_API_CONTRACT: &str = "{api}";\n'
    return f'{head}pub const CAPABILITIES: &[Capability] = &[\n{body}];\n'


def fragment(surface="http", api="unchanged", caps="none:why") -> str:
    return f"- A change.\n<!-- compat: surface={surface} api={api} capabilities={caps} -->\n"


F = "changelog.d/x.breaking.md"


class Check(unittest.TestCase):
    def errors(self, base, head, fragments, **kw):
        kw.setdefault("read_file", READ)
        return lint.check(base, head, fragments, **kw)

    def has(self, errors, text):
        self.assertTrue(any(text in e for e in errors), errors)

    # -- the registry ----------------------------------------------------
    def test_parse_rows_reads_whole_literals(self):
        rows, problems = lint.parse_rows(table("1..1", row("a.b", "Cli", "Retired", "has } brace and name: \\\"x\\\"")))
        self.assertEqual(problems, [])
        self.assertEqual(rows["a.b"]["surface"], "cli")
        self.assertFalse(rows["a.b"]["active"])
        self.assertEqual(list(rows), ["a.b"])  # the `name:` inside the summary is not a row

    def test_parse_table_active_names_and_range(self):
        names, api = lint.parse_table(table("1..1", "a.b", row("c.d", status="Retired")))
        self.assertEqual((names, (api["min"], api["max"])), (frozenset({"a.b"}), (1, 1)))
        self.assertEqual(lint.parse_table(None), (frozenset(), None))

    def test_incomplete_row_is_a_problem(self):
        _, problems = lint.parse_rows('pub const CAPABILITIES: &[Capability] = &[ Capability { name: "a.b", surface: Surface::Http }, ];')
        self.has(problems, "lacks status, summary, test")

    def test_unsorted_and_bad_names(self):
        self.has(self.errors(None, table("1..1", "b.b", "a.a"), {}), "not sorted")
        self.has(self.errors(None, table("1..1", "Bad.name"), {}), "not dotted lowercase")
        self.has(self.errors(None, table("1..1", "_x.y"), {}), "not dotted lowercase")
        self.has(self.errors(None, table("1..1", "1x.y"), {}), "not dotted lowercase")

    def test_active_row_needs_an_existing_test(self):
        self.has(self.errors(None, table("1..1", row("a.b", test="nope")), {}), "needs `test:")
        self.has(self.errors(None, table("1..1", row("a.b", test="crates/x/missing.rs::f")), {}), "does not exist")
        self.has(self.errors(None, table("1..1", row("a.b", test=f"{TEST_FILE}::absent")), {}), "has no `fn absent`")
        self.assertEqual(self.errors(table("1..1"), table("1..1", row("a.b", status="Retired", test="")), {}), [])

    def test_a_promise_never_changes(self):
        base = table("1..1", row("a.b", summary="one"))
        self.has(self.errors(base, table("1..1", row("a.b", summary="two")), {F: fragment()}), "changed its promise")
        self.has(self.errors(base, table("1..1", row("a.b", surface="Cli")), {F: fragment()}), "changed surface")

    def test_a_row_is_never_deleted(self):
        base = table("1..1", "a.b")
        self.has(self.errors(base, table("1..1"), {F: fragment(caps="-a.b")}), "was deleted")

    def test_retire_and_restore(self):
        active, retired = table("1..1", "a.b"), table("1..1", row("a.b", status="Retired"))
        self.assertEqual(self.errors(active, retired, {F: fragment(caps="-a.b")}), [])
        self.assertEqual(self.errors(retired, active, {F: fragment(caps="+a.b")}), [])  # the identical promise
        reworded = table("1..1", row("a.b", summary="different"))
        self.has(self.errors(retired, reworded, {F: fragment(caps="+a.b")}), "changed its promise")

    def test_a_new_retired_row_changes_nothing(self):
        self.assertEqual(self.errors(table("1..1"), table("1..1", row("a.b", status="Retired")), {}), [])

    # -- trailers ---------------------------------------------------------
    def test_no_change_passes(self):
        self.assertEqual(self.errors(table("1..1", "a.b"), table("1..1", "a.b"), {}), [])
        self.assertEqual(self.errors(table("1..1", "a.b"), table("1..1", "a.b"), {F: fragment()}), [])

    def test_missing_trailer_on_breaking_and_changed(self):
        self.has(self.errors(None, None, {F: "- A change.\n"}), "exactly one")
        self.has(self.errors(None, None, {"changelog.d/y.changed.md": "- A change.\n"}), "exactly one")
        self.assertEqual(self.errors(None, None, {"changelog.d/y.fixed.md": "- A fix.\n"}), [])

    def test_optional_trailer_is_validated_when_present(self):
        self.has(self.errors(None, None, {"changelog.d/y.added.md": fragment(surface="web")}), "surface=")

    def test_malformed_trailer_fields(self):
        for bad in (fragment(surface="web"), fragment(api="major"), fragment(caps="none"),
                    fragment(caps="none:"), fragment(caps="a.b"), fragment(caps="+Bad"), fragment(surface="http,http"),
                    fragment(surface="")):
            self.assertTrue(self.errors(None, None, {F: bad}), bad)

    def test_surface_list_accepted(self):
        for surface in (*lint.SURFACES, "http,cli,pg"):
            self.assertEqual(self.errors(table("1..1"), table("1..1"), {F: fragment(surface=surface)}), [])

    def test_none_only_with_unchanged_api(self):
        self.has(self.errors(None, table("1..1"), {F: fragment(api="reset", caps="none:x")},
                             base_lib='pub const HTTP_API_CONTRACT: &str = "0.14";'), "only with api=unchanged")

    def test_envelope_move_names_http(self):
        self.has(self.errors(None, table("1..1", "a.b"), {F: fragment(surface="cli", api="reset", caps="+a.b")},
                             base_lib='pub const HTTP_API_CONTRACT: &str = "0.14";'), "include http")

    def test_a_delta_must_match_the_registry_and_the_surface(self):
        base, head = table("1..1"), table("1..1", row("a.b", surface="Pg"))
        self.assertEqual(self.errors(base, head, {F: fragment(surface="pg", caps="+a.b")}), [])
        self.has(self.errors(base, head, {F: fragment(surface="http", caps="+a.b")}), "belongs to surface pg")
        self.has(self.errors(base, head, {F: fragment(surface="http,pg", caps="+x.y")}), "did not make that change")
        self.has(self.errors(base, head, {F: fragment(surface="pg")}), "no fragment declares it")
        self.has(self.errors(base, head, {}), "adds no fragment")

    def test_an_empty_delta_cannot_hide_a_table_change(self):
        self.has(self.errors(table("1..1"), table("1..1", "a.b"), {F: fragment(caps="none:whatever")}), "no fragment declares")

    # -- the diff, not the title -------------------------------------------
    def test_public_change_needs_a_decision_whatever_the_title_or_label(self):
        for path in ("openapi.json", lint.TABLE):
            self.has(self.errors(table("1..1"), table("1..1"), {}, changed_paths={path}), "records the decision")
        self.assertEqual(self.errors(table("1..1"), table("1..1"), {"changelog.d/y.added.md": fragment()},
                                     changed_paths={"openapi.json"}), [])
        self.assertEqual(self.errors(table("1..1"), table("1..1"), {}, changed_paths={"docs/x.md"}), [])

    # -- the envelope range ------------------------------------------------
    def test_parse_api_reads_the_range_or_the_legacy_literal(self):
        self.assertEqual(lint.parse_api(table("1..3", deprecated="1, 2")),
                         {"min": 1, "max": 3, "deprecated": [1, 2], "legacy": None})
        self.assertEqual(lint.parse_api(None, 'pub const HTTP_API_CONTRACT: &str = "0.14";')["legacy"], "0.14")
        self.assertIsNone(lint.parse_api(None))
        self.assertEqual(lint.parse_table(table("1..1", "a.b", row("c.d", status="Retired")))[0], frozenset({"a.b"}))

    def test_the_range_moves_only_with_a_fragment_that_says_so(self):
        self.has(self.errors(table("1..1"), table("1..2"), {F: fragment()}), "no fragment says api=add")
        self.has(self.errors(table("1..2"), table("1..1"), {F: fragment()}), "only moves up")
        self.has(self.errors(table("1..1"), table("1..1"), {F: fragment(api="add", caps="+a.b")}), "range is unchanged")
        self.has(self.errors(table("1..1"), table("1..2"), {F: fragment(api="reset", caps="none:x")}), "only with api=unchanged")
        self.has(self.errors(table("1..1"), table("1..2", "a.b"), {F: fragment(api="retire", caps="+a.b")}), "makes the move 'add'")
        self.has(self.errors(table("1..1"), table("1..2", "a.b"), {F: fragment(surface="cli", api="add", caps="+a.b")}), "include http")

    def test_a_malformed_range(self):
        self.has(self.errors(table("1..1"), table("2..1"), {F: fragment()}), "empty")
        self.has(self.errors(table("1..1"), table("0..1"), {F: fragment()}), "below 1")
        self.has(self.errors(table("1..2"), table("1..2", deprecated="3"), {F: fragment()}), "not inside")
        self.has(self.errors(table("1..1"), table("2..3", "a.b"), {F: fragment(api="add", caps="+a.b")}), "separate changes")

    def test_old_trailer_field_is_renamed(self):
        old = "- A change.\n<!-- compat: surface=http contract=unchanged capabilities=none:why -->\n"
        self.has(self.errors(None, None, {F: old}), "now `api=`")

    def test_reset_is_the_one_fixed_transition(self):
        head = table("1..1", "a.b")
        ok = {F: fragment(api="reset", caps="+a.b")}
        self.assertEqual(self.errors(None, head, ok, base_lib='pub const HTTP_API_CONTRACT: &str = "0.14";'), [])
        self.assertEqual(self.errors('pub const HTTP_API_CONTRACT: &str = "0.14";', head, ok), [])
        self.has(self.errors(None, head, ok, base_lib='pub const HTTP_API_CONTRACT: &str = "0.17";'), "one fixed reset")
        self.has(self.errors(None, table("1..2", "a.b"), ok, base_lib='pub const HTTP_API_CONTRACT: &str = "0.14";'), "one fixed reset")
        # Once declared, a reset is just another move and is refused.
        self.has(self.errors(table("1..1", "a.b"), table("1..2", "a.b"), {F: fragment(api="reset", caps="+x.y")}), "makes the move 'add'")

    def test_add_needs_a_version_that_is_not_yet_released(self):
        base, head = table("1..1"), table("1..2", "a.b")
        ok = {F: fragment(api="add", caps="+a.b")}
        self.assertEqual(self.errors(base, head, ok, released_api_max=1), [])
        self.has(self.errors(base, table("1..2", "a.b"), ok, released_api_max=2), "already released")

    def test_retire_needs_a_deprecation_window(self):
        base = table("1..2", deprecated="1")
        head = table("2..2", deprecated="")
        ok = {F: fragment(api="retire", caps="+a.b")}
        head = table("2..2", "a.b")
        day = datetime.timedelta(days=1)
        now = datetime.datetime(2027, 3, 1, tzinfo=datetime.timezone.utc)
        early = lambda v: ((0, 18), now - 90 * day)  # noqa: E731
        self.assertEqual(self.errors(base, head, ok, released={(0, 18), (0, 19), (0, 20)}, listing=early, now=now), [])
        self.has(self.errors(base, head, ok, released={(0, 18), (0, 19)}, listing=early, now=now), "1 released minor")
        self.has(self.errors(base, head, ok, released={(0, 18), (0, 19), (0, 20)},
                             listing=lambda v: ((0, 18), now - 10 * day), now=now), "10 day(s)")
        self.has(self.errors(base, head, ok, released={(0, 20)}, listing=lambda v: None, now=now), "never listed")
        undeclared = table("1..2")
        self.has(self.errors(undeclared, head, ok, released={(0, 20)}, listing=early, now=now), "without having been listed")

    def test_listing_a_deprecation_needs_its_fragment(self):
        base, head = table("1..2"), table("1..2", deprecated="1")
        self.has(self.errors(base, head, {F: fragment()}), "deprecated.md")
        self.assertEqual(self.errors(base, head, {"changelog.d/old-envelope.deprecated.md": "- Envelope 1 is deprecated.\n"}), [])

    def test_released_api_max_reads_declared_stable_rows(self):
        manifest = ('{"releases": [{"release": "0.17.1", "channel": "stable", "declared": false},'
                    '{"release": "0.18.0", "channel": "stable", "declared": true, "api": {"min": 1, "max": 2}},'
                    '{"release": "0.19.0-edge", "channel": "edge", "declared": true, "api": {"min": 1, "max": 3}}]}')
        self.assertEqual(lint.released_api_max_of(manifest), 2)
        self.assertIsNone(lint.released_api_max_of(None))
        self.assertIsNone(lint.released_api_max_of('{"releases": []}'))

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
