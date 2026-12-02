#!/usr/bin/env python3
"""Cases for scripts/release-manifest.py (`--self-test` runs them)."""

from __future__ import annotations

import copy
import importlib.util
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).parent
_SPEC = importlib.util.spec_from_file_location("release_manifest", HERE / "release-manifest.py")
assert _SPEC is not None and _SPEC.loader is not None
manifest = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = manifest
_SPEC.loader.exec_module(manifest)

NAMES = ["a.b", "c.d"]


def declared(release: str, low=1, high=1, channel="stable", names=NAMES) -> dict:
    return {"release": release, "channel": channel, "declared": True,
            "api": {"min": low, "max": high, "deprecated": []}, "gq": {"min": 2, "max": 2},
            "internal_schema": {"writes": 19, "serves": [14, 19]}, "requirements": list(names)}


def legacy(release: str, contract="0.14") -> dict:
    return {"release": release, "channel": "stable", "declared": False, "http_contract": contract,
            "api": {"min": 0, "max": 0, "deprecated": []}, "requirements": []}


def doc(*rows: dict) -> dict:
    return {"format": 1, "first_declaring": "0.18.0", "releases": list(rows)}


class Validate(unittest.TestCase):
    def errors(self, *rows):
        return manifest.validate(doc(*rows))

    def has(self, errors, text):
        self.assertTrue(any(text in e for e in errors), errors)

    def test_the_checked_in_manifest_is_valid(self):
        self.assertEqual(manifest.validate(manifest.load(str(HERE.parent / manifest.DEFAULT))), [])

    def test_a_good_manifest(self):
        self.assertEqual(self.errors(legacy("0.17.1"), declared("0.18.0"), declared("0.19.0", 1, 2),
                                     declared("edge", 1, 2, channel="edge")), [])

    def test_the_capability_digest_and_stamps_are_gone(self):
        for retired in ("capabilities", "capabilities_digest", "cli_capabilities", "gq_languages"):
            bad = declared("0.18.0")
            bad[retired] = []
            self.has(self.errors(bad), "revision-3 row")

    def test_no_declared_row_precedes_the_first_declaring_release(self):
        self.has(self.errors(declared("0.17.1")), "declared before the first declaring release")
        self.has(self.errors(legacy("0.18.0")), "must declare")

    def test_rows_are_sorted_unique_and_edge_is_last(self):
        self.has(self.errors(declared("0.19.0"), declared("0.18.0")), "sorted")
        self.has(self.errors(declared("0.18.0"), declared("0.18.0")), "twice")
        self.has(self.errors(declared("edge", channel="edge"), declared("0.18.0")), "before the `edge` row")
        self.has(self.errors(declared("0.18.0-rc1")), "X.Y.Z")

    def test_a_declared_row_needs_a_legal_range_and_clean_names(self):
        self.has(self.errors(declared("0.18.0", 2, 1)), "not a legal range")
        self.assertEqual(self.errors(declared("0.18.0", 0, 1)), [])  # envelope 0 stays served for the window
        self.has(self.errors(declared("0.18.0", names=["B.x"])), "dotted lowercase")
        self.has(self.errors(declared("0.18.0", names=["b.x", "a.y"])), "sorted")
        broken = declared("0.18.0")
        del broken["gq"]
        self.has(self.errors(broken), "gq is")

    def test_an_undeclared_row_records_only_the_legacy_contract(self):
        bad = legacy("0.17.1", "x")
        self.has(self.errors(bad), "legacy `http_contract`")
        bad = legacy("0.17.1")
        bad["requirements"] = ["a.b"]
        self.has(self.errors(bad), "no requirements")
        bad = legacy("0.17.1")
        bad["api"] = {"min": 1, "max": 1, "deprecated": []}
        self.has(self.errors(bad), "envelope 0")


class Matrix(unittest.TestCase):
    ROWS = [legacy("0.16.0"), legacy("0.17.1"), declared("0.18.0", 0, 1), declared("0.19.0", 1, 2),
            declared("0.20.0", 2, 2), declared("edge", 2, 3, channel="edge")]

    def kinds(self, speaks, last=3):
        return [(r["kind"], r["release"], r["expect"]) for r in manifest.matrix(doc(*self.ROWS), speaks, last)]

    def test_a_new_client_meets_serving_rows_the_refusing_envelope_zero_rows_edge_and_the_pin(self):
        self.assertEqual(self.kinds({1}), [
            ("release", "0.18.0", "serves"), ("release", "0.19.0", "serves"),
            ("legacy-envelope-0", "0.16.0", "refuses"), ("legacy-envelope-0", "0.17.1", "refuses"),
            ("managed-pin", None, "serves")])
        self.assertEqual(self.kinds({2}, last=1), [
            ("release", "0.20.0", "serves"), ("legacy-envelope-0", "0.17.1", "refuses"),
            ("edge", "edge", "serves"), ("managed-pin", None, "serves")])

    def test_an_old_client_is_served_by_envelope_zero_rows(self):
        kinds = self.kinds({0}, last=2)
        self.assertIn(("legacy-envelope-0", "0.17.1", "serves"), kinds)
        self.assertIn(("release", "0.18.0", "serves"), kinds)

    def test_a_row_before_the_envelope_is_never_a_release_row_for_it(self):
        self.assertNotIn(("release", "0.17.1", "serves"), self.kinds({1, 2, 3}, last=99))


class GenerateAndAdd(unittest.TestCase):
    SOURCE = (
        'pub const API_MIN: u32 = 0;\npub const API_MAX: u32 = 1;\npub const API_DEPRECATED: &[u32] = &[0];\n'
        'pub const GQ_MIN: u32 = 2;\npub const GQ_MAX: u32 = 2;\n'
        'pub const REQUIREMENTS: &[Requirement] = &[\n'
        '    Requirement { name: "a.b", summary: "s" },\n'
        '    Requirement { name: "c.d", summary: "s" },\n'
        '];\n')
    VERSION = {"version": "0.18.0", "channel": "stable", "commit": "a" * 40,
               "api": {"min": 1, "max": 1, "deprecated": []}, "gq": {"min": 2, "max": 2},
               "internal_schema": {"writes": 19, "serves": [14, 19]}, "requirements": []}

    def test_the_row_comes_from_the_server_table(self):
        row = manifest.generate(self.VERSION, self.SOURCE, "stable", "2026-12-20T00:00:00Z")
        self.assertEqual(row["requirements"], ["a.b", "c.d"])
        self.assertEqual(row["api"], {"min": 0, "max": 1, "deprecated": [0]})
        self.assertEqual(row["gq"], {"min": 2, "max": 2})
        self.assertEqual((row["release"], row["channel"], row["declared"]), ("0.18.0", "stable", True))
        self.assertEqual(manifest.validate(doc(row)), [])

    def test_an_edge_build_is_the_rolling_edge_row(self):
        version = {**self.VERSION, "version": "0.19.0-edge+9c2b367"}
        row = manifest.generate(version, self.SOURCE, "edge", None)
        self.assertEqual((row["release"], row["channel"], row["build"]), ("edge", "edge", "0.19.0-edge+9c2b367"))

    def test_add_replaces_a_row_and_keeps_the_order(self):
        base = doc(legacy("0.17.1"), declared("0.19.0"), declared("edge", channel="edge"))
        result = manifest.add(base, declared("0.18.0"))
        self.assertEqual([r["release"] for r in result["releases"]], ["0.17.1", "0.18.0", "0.19.0", "edge"])
        replaced = manifest.add(result, declared("edge", 1, 2, channel="edge"))
        self.assertEqual(replaced["releases"][-1]["api"]["max"], 2)
        self.assertEqual(len(replaced["releases"]), 4)
        self.assertEqual(manifest.validate(replaced), [])
        copy.deepcopy(base)  # the input is not mutated
        self.assertEqual(len(base["releases"]), 3)


def run_all() -> int:
    suite = unittest.TestSuite(unittest.defaultTestLoader.loadTestsFromTestCase(case)
                               for case in (Validate, Matrix, GenerateAndAdd))
    return 0 if unittest.TextTestRunner(verbosity=1).run(suite).wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(run_all())
