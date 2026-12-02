#!/usr/bin/env python3
"""Cases for scripts/classify-openapi.py.

Unit cases feed the classifier hand-written oasdiff entries. Replay cases write
small specs, run the pinned `oasdiff` with the checked-in policy
(`.github/oasdiff-severity.txt`, `--flatten-allof`) and classify its real
output. The binary is `$OASDIFF`, `/tmp/oasdiff/oasdiff` or `oasdiff` on the
PATH; without one the replay cases are skipped, unless `OASDIFF_REQUIRED=1`
(the `OpenAPI Classification` job) makes a missing binary a failure.
"""

from __future__ import annotations

import copy
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).parent
_SPEC = importlib.util.spec_from_file_location("classify_openapi", HERE / "classify-openapi.py")
assert _SPEC is not None and _SPEC.loader is not None
classify = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = classify
_SPEC.loader.exec_module(classify)

POLICY = HERE.parent / ".github" / "oasdiff-severity.txt"
HEADER = "Omnigraph-Api"
LEGACY_HEADER = "Omnigraph-Http-Api"


def find_oasdiff() -> str | None:
    for candidate in (os.environ.get("OASDIFF"), "/tmp/oasdiff/oasdiff", shutil.which("oasdiff")):
        if candidate and Path(candidate).is_file():
            return candidate
    return None


def api(low: int = 1, high: int | None = None, deprecated: list[int] | None = None) -> dict:
    return {"min": low, "max": low if high is None else high, "deprecated": deprecated or [], "legacy": None}


LEGACY = {"min": None, "max": None, "deprecated": [], "legacy": "0.14"}


def spec(versions: int | tuple[int, ...] = 1, legacy: str | None = None) -> dict:
    """A small spec; the admission header lists the envelope `versions`, or is
    the retired string header of the legacy contract `legacy`."""
    if legacy is not None:
        header = {"name": LEGACY_HEADER, "in": "header", "required": True, "schema": {"type": "string", "enum": [legacy]}}
    else:
        values = [versions] if isinstance(versions, int) else list(versions)
        header = {"name": HEADER, "in": "header", "required": True, "schema": {"type": "integer", "enum": values}}
    error = {"type": "object", "required": ["error"], "properties": {"error": {"type": "string"}}}
    return {
        "openapi": "3.0.3", "info": {"title": "t", "version": "1"},
        "paths": {
            "/things": {"get": {
                "operationId": "list_things",
                "parameters": [
                    header,
                    {"name": "q", "in": "query", "required": False, "schema": {"type": "string"}},
                ],
                "responses": {
                    "200": {"description": "ok", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Out"}}}},
                    "404": {"description": "missing", "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Err"}}}},
                },
            }},
            "/old": {"get": {
                "operationId": "old", "deprecated": True,
                "responses": {"200": {"description": "ok"}},
            }},
        },
        "components": {"schemas": {
            "Out": {"type": "object", "required": ["a"], "properties": {
                "a": {"type": "string"}, "b": {"type": "string"}, "kind": {"type": "string", "enum": ["x", "y"]}}},
            "Err": error,
        }},
    }


def out(doc: dict) -> dict:
    return doc["components"]["schemas"]["Out"]["properties"]


def mutate(fn, versions: int | tuple[int, ...] = 1) -> dict:
    doc = spec(versions)
    fn(doc)
    return doc


class Unit(unittest.TestCase):
    ERR = {"id": "response-optional-property-removed", "level": 3, "operation": "GET", "path": "/things", "text": "removed `b`"}
    WARN = {"id": "request-parameter-pattern-changed", "level": 2, "operation": "GET", "path": "/things", "text": "pattern"}
    ENUM = {"id": "response-property-enum-value-added", "level": 2, "operation": "GET", "path": "/things",
            "text": "added the new `z` enum value to the `kind` response property for the response status `200`"}
    HEADER = {"id": "request-parameter-enum-value-removed", "level": 3, "operation": "GET", "path": "/things",
              "text": "removed the enum value `1` from the `header` request parameter `Omnigraph-Api`"}
    LEGACY_REMOVED = {"id": "request-parameter-removed", "level": 3, "operation": "GET", "path": "/things",
                      "text": "deleted the `header` request parameter `Omnigraph-Http-Api`"}
    NEW_HEADER = {"id": "new-required-request-parameter", "level": 3, "operation": "GET", "path": "/things",
                  "text": "added the new required `header` request parameter `Omnigraph-Api` to the endpoint"}
    ADD = {"id": "endpoint-added", "level": 1, "operation": "GET", "path": "/new", "text": "added"}

    def run_classify(self, changes, base=api(1), head=api(1), released_api_max=None, **kw):
        return classify.classify(changes, base, head, released_api_max=released_api_max, **kw)

    def test_admission_changes_are_separate_and_never_justify_an_added_version(self):
        markdown, ok = self.run_classify([self.HEADER], api(1), api(1, 2), 1)
        self.assertFalse(ok)
        self.assertIn("no wire ERR", markdown)
        self.assertIn("reported separately", markdown)
        self.assertTrue(self.run_classify([self.HEADER, self.ERR], api(1), api(1, 2), 1)[1])

    def test_the_first_move_is_an_ordinary_deprecation_without_a_wire_err(self):
        # The legacy header stays served as envelope 0; the envelope header arrives: both are admission.
        first = api(0, 1, [0])
        self.assertTrue(self.run_classify([self.NEW_HEADER], LEGACY, first)[1])
        self.assertTrue(self.run_classify([], LEGACY, first)[1])
        # Any other move from the legacy contract is not legal.
        self.assertFalse(self.run_classify([self.NEW_HEADER], {**LEGACY, "legacy": "0.15"}, first)[1])
        self.assertFalse(self.run_classify([self.NEW_HEADER], LEGACY, api(1))[1])

    def test_a_break_in_a_released_version_needs_the_next_version(self):
        self.assertFalse(self.run_classify([self.ERR], api(1), api(1), 1)[1])
        self.assertTrue(self.run_classify([self.ERR], api(1), api(1, 2), 1)[1])

    def test_a_second_break_inside_an_unreleased_version_needs_no_new_value(self):
        for released in (None, 0):
            markdown, ok = self.run_classify([self.ERR], api(1), api(1), released)
            self.assertTrue(ok)
            self.assertIn("second break", markdown)

    def test_retiring_a_version_needs_no_wire_err(self):
        self.assertTrue(self.run_classify([self.HEADER], api(1, 2), api(2), 2)[1])

    def test_an_illegal_range_move_fails(self):
        markdown, ok = self.run_classify([], api(1, 2), api(1))
        self.assertFalse(ok)
        self.assertIn("only moves up", markdown)

    def test_warns_are_never_ignored(self):
        markdown, ok = self.run_classify([self.WARN])
        self.assertFalse(ok)
        self.assertIn("WARN", markdown)
        self.assertTrue(self.run_classify([self.WARN], acknowledged=True)[1])

    def test_response_enum_additions_are_review_required_off_the_allowlist(self):
        self.assertFalse(self.run_classify([self.ENUM])[1])
        self.assertTrue(self.run_classify([self.ENUM], acknowledged=True)[1])
        self.assertTrue(self.run_classify([self.ENUM], extensible=frozenset({"kind"}))[1])
        self.assertFalse(self.run_classify([self.ENUM], extensible=frozenset({"other"}))[1])

    def test_removal_after_deprecation_needs_acknowledgement_and_the_floor(self):
        removal = {"id": "api-removed-with-deprecation", "level": 2, "operation": "GET", "path": "/old", "text": "removed"}
        self.assertFalse(self.run_classify([removal])[1])
        self.assertTrue(self.run_classify([removal], acknowledged=True)[1])
        markdown, ok = self.run_classify([removal], acknowledged=True, floors={"GET /old": "deprecated in v0.17.1, less than 14 days ago"})
        self.assertFalse(ok)
        self.assertIn("floor", markdown)

    def test_additive_operations_are_a_note(self):
        markdown, ok = self.run_classify([self.ADD])
        self.assertTrue(ok)
        self.assertIn("already rejects", markdown)

    def test_require_and_gq_headers_are_admission(self):
        for header in ("Omnigraph-Require", "Omnigraph-Gq"):
            change = {"id": "new-optional-request-parameter", "level": 1, "operation": "GET", "path": "/things",
                      "text": f"added the new optional `header` request parameter `{header}` to the endpoint"}
            self.assertTrue(classify.is_admission(change), header)

    def test_allowlist_parsing_ignores_comments(self):
        self.assertEqual(classify.load_allowlist("# c\nkind  # why\n\nstatus\n"), frozenset({"kind", "status"}))
        self.assertEqual(classify.load_allowlist(Path(classify.__file__).parent.parent.joinpath(
            ".github/oasdiff-extensible-enums.txt").read_text()), frozenset())


BINARY = find_oasdiff()
REQUIRED = os.environ.get("OASDIFF_REQUIRED") == "1"


class Replay(unittest.TestCase):
    """The real pinned oasdiff with the checked-in policy."""

    @classmethod
    def setUpClass(cls):
        if BINARY is None:
            if REQUIRED:
                raise AssertionError("OASDIFF_REQUIRED=1 but no oasdiff binary was found")
            raise unittest.SkipTest("no oasdiff binary ($OASDIFF, /tmp/oasdiff/oasdiff or PATH): replay cases skipped")
        cls.version = subprocess.run([BINARY, "--version"], capture_output=True, text=True).stdout.strip()

    def changes(self, head: dict, base: dict | None = None) -> list[dict]:
        with tempfile.TemporaryDirectory() as directory:
            a, b = Path(directory, "base.json"), Path(directory, "head.json")
            a.write_text(json.dumps(base or spec()))
            b.write_text(json.dumps(head))
            result = subprocess.run([BINARY, "changelog", str(a), str(b), "--flatten-allof", "--severity-levels", str(POLICY),
                                     "--format", "json"], capture_output=True, text=True, check=True)
        return json.loads(result.stdout or "[]") or []

    def verdict(self, head, *, base_api=api(1), head_api=api(1), released_api_max=1, base=None, **kw):
        changes = self.changes(head, base or spec(1))
        return changes, classify.classify(changes, base_api, head_api,
                                          released_api_max=released_api_max, **kw)

    def ids(self, changes):
        return {c["id"] for c in changes}

    def test_unchanged_spec_is_clean(self):
        changes, (markdown, ok) = self.verdict(spec())
        self.assertEqual(changes, [])
        self.assertTrue(ok)

    def test_removing_an_optional_response_field_is_a_break(self):
        # The class of the reverted discovery change: optional in the schema, documented as always sent.
        changes, (_, ok) = self.verdict(mutate(lambda d: out(d).pop("b")))
        self.assertIn("response-optional-property-removed", self.ids(changes))
        self.assertFalse(ok)

    def test_narrowing_a_response_enum_is_a_break(self):
        changes, (_, ok) = self.verdict(mutate(lambda d: out(d)["kind"].update(enum=["x"])))
        self.assertIn("response-property-enum-value-removed", self.ids(changes))
        self.assertFalse(ok)

    def test_widening_a_response_enum_needs_review_unless_allowlisted(self):
        head = mutate(lambda d: out(d)["kind"].update(enum=["x", "y", "z"]))
        changes, (_, ok) = self.verdict(head)
        self.assertIn("response-property-enum-value-added", self.ids(changes))
        self.assertFalse(ok)
        self.assertTrue(self.verdict(head, acknowledged=True)[1][1])
        self.assertTrue(self.verdict(head, extensible=frozenset({"kind"}))[1][1])

    def test_removing_a_request_parameter_is_a_break(self):
        def drop(doc):
            doc["paths"]["/things"]["get"]["parameters"] = doc["paths"]["/things"]["get"]["parameters"][:1]
        changes, (_, ok) = self.verdict(mutate(drop))
        self.assertIn("request-parameter-removed", self.ids(changes))
        self.assertFalse(ok)

    def test_retyping_a_response_field_is_a_break(self):
        changes, (_, ok) = self.verdict(mutate(lambda d: out(d).update(a={"type": "integer"})))
        self.assertTrue(self.ids(changes) & {"response-property-type-changed", "response-body-type-changed"})
        self.assertFalse(ok)

    def test_removing_a_status_is_a_break(self):
        changes, (_, ok) = self.verdict(mutate(lambda d: d["paths"]["/things"]["get"]["responses"].pop("404")))
        self.assertIn("response-non-success-status-removed", self.ids(changes))
        self.assertFalse(ok)

    def test_changing_the_media_type_is_a_break(self):
        def swap(doc):
            content = doc["paths"]["/things"]["get"]["responses"]["200"]["content"]
            content["text/plain"] = content.pop("application/json")
        changes, (_, ok) = self.verdict(mutate(swap))
        self.assertIn("response-media-type-removed", self.ids(changes))
        self.assertFalse(ok)

    def test_a_break_inside_an_unreleased_version_needs_no_new_value(self):
        self.assertTrue(self.verdict(mutate(lambda d: out(d).pop("b")), released_api_max=None)[1][1])

    def test_a_break_in_a_released_version_adds_the_next(self):
        head = mutate(lambda d: out(d).pop("b"), (1, 2))
        self.assertFalse(self.verdict(mutate(lambda d: out(d).pop("b")))[1][1])
        changes, (_, ok) = self.verdict(head, head_api=api(1, 2))
        self.assertTrue(ok, changes)

    def test_widening_a_response_with_a_new_optional_field_is_info(self):
        changes, (_, ok) = self.verdict(mutate(lambda d: out(d).update(c={"type": "string"})))
        self.assertEqual(self.ids(changes), {"response-optional-property-added"})
        self.assertTrue(ok)

    def test_removal_after_deprecation_is_classified_and_acknowledged(self):
        changes, (_, ok) = self.verdict(mutate(lambda d: d["paths"].pop("/old")))
        self.assertTrue(any(i.endswith("removed-with-deprecation") or i.startswith("api-") for i in self.ids(changes)), changes)
        self.assertFalse(ok)  # needs the pull request's compat trailer
        self.assertTrue(self.verdict(mutate(lambda d: d["paths"].pop("/old")), acknowledged=True)[1][1])

    def test_adding_a_version_cannot_justify_itself(self):
        # Only the admission enum changes, as a derived header always does when a version is added.
        changes = self.changes(spec((1, 2)), spec(1))
        self.assertTrue(changes and all(classify.is_admission(c) for c in changes), changes)
        _, ok = classify.classify(changes, api(1), api(1, 2), released_api_max=1)
        self.assertFalse(ok)

    def test_retiring_a_version_passes_on_the_admission_change_alone(self):
        changes = self.changes(spec(2), spec((1, 2)))
        self.assertTrue(changes and all(classify.is_admission(c) for c in changes), changes)
        _, ok = classify.classify(changes, api(1, 2), api(2), released_api_max=2)
        self.assertTrue(ok)

    def test_the_first_move_passes_on_the_header_swap_alone(self):
        changes = self.changes(spec(1), spec(legacy="0.14"))
        self.assertTrue(changes and all(classify.is_admission(c) for c in changes), changes)
        _, ok = classify.classify(changes, LEGACY, api(0, 1, [0]), released_api_max=None)
        self.assertTrue(ok)

    def test_a_flattened_allof_is_not_a_removal(self):
        head = copy.deepcopy(spec())
        head["components"]["schemas"]["Out"] = {"allOf": [
            {"type": "object", "required": ["a"], "properties": {"a": {"type": "string"}}},
            {"type": "object", "properties": {"b": {"type": "string"}, "kind": {"type": "string", "enum": ["x", "y"]}}}]}
        changes, (_, ok) = self.verdict(head)
        self.assertNotIn("response-optional-property-removed", self.ids(changes))
        self.assertNotIn("response-required-property-removed", self.ids(changes))
        self.assertTrue(ok, changes)


def run_all() -> int:
    loader = unittest.defaultTestLoader
    suite = unittest.TestSuite(loader.loadTestsFromTestCase(case) for case in (Unit, Replay))
    return 0 if unittest.TextTestRunner(verbosity=1).run(suite).wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(run_all())
