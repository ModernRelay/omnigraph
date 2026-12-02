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
            "api": {"min": low, "max": high, "deprecated": []}, "gq_languages": ["2"],
            "internal_schema": {"writes": 19, "serves": [14, 19]}, "capabilities": list(names),
            "capabilities_digest": manifest.capabilities_digest(names)}


def legacy(release: str, contract="0.14") -> dict:
    return {"release": release, "channel": "stable", "declared": False, "http_contract": contract, "api": None,
            "capabilities": [], "capabilities_digest": None}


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

    def test_the_digest_is_the_hash_of_the_sorted_names(self):
        self.assertEqual(manifest.capabilities_digest(["b", "a"]), manifest.capabilities_digest(["a", "b"]))
        self.assertEqual(len(manifest.capabilities_digest(["a"])), 16)
        bad = declared("0.18.0")
        bad["capabilities_digest"] = "0" * 16
        self.has(self.errors(bad), "capabilities_digest")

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
        self.has(self.errors(declared("0.18.0", 0, 1)), "not a legal range")
        self.has(self.errors(declared("0.18.0", names=["B.x"])), "dotted lowercase")
        self.has(self.errors(declared("0.18.0", names=["b.x", "a.y"])), "sorted")
        broken = declared("0.18.0")
        del broken["gq_languages"]
        self.has(self.errors(broken), "gq_languages")

    def test_an_undeclared_row_records_only_the_legacy_contract(self):
        bad = legacy("0.17.1", "x")
        self.has(self.errors(bad), "legacy `http_contract`")
        bad = legacy("0.17.1")
        bad["capabilities"] = ["a.b"]
        self.has(self.errors(bad), "no capabilities")


class Matrix(unittest.TestCase):
    ROWS = [legacy("0.17.1"), declared("0.18.0"), declared("0.19.0", 1, 2), declared("0.20.0", 2, 2),
            declared("edge", 2, 3, channel="edge")]

    def kinds(self, speaks, last=3):
        return [(r["kind"], r["release"]) for r in manifest.matrix(doc(*self.ROWS), speaks, last)]

    def test_rows_whose_range_intersects_plus_edge_and_the_managed_pin(self):
        self.assertEqual(self.kinds({1}), [("release", "0.18.0"), ("release", "0.19.0"), ("managed-pin", None)])
        self.assertEqual(self.kinds({2}), [("release", "0.19.0"), ("release", "0.20.0"), ("edge", "edge"),
                                           ("managed-pin", None)])
        self.assertEqual(self.kinds({1, 2}, last=2), [("release", "0.19.0"), ("release", "0.20.0"),
                                                       ("edge", "edge"), ("managed-pin", None)])

    def test_legacy_rows_are_never_a_server_for_the_envelope(self):
        self.assertNotIn(("release", "0.17.1"), self.kinds({1, 2, 3}, last=99))


class GenerateAndAdd(unittest.TestCase):
    SOURCE = (
        'pub const CAPABILITIES: &[Capability] = &[\n'
        '    Capability { name: "a.b", surface: Surface::Http, holder: Holder::Server, status: Status::Active, summary: "s", test: "t.rs::f" },\n'
        '    Capability { name: "c.d", surface: Surface::Cli, holder: Holder::Cli, status: Status::Active, summary: "s", test: "t.rs::f" },\n'
        '    Capability { name: "e.f", surface: Surface::Pg, holder: Holder::Both, status: Status::Active, summary: "s", test: "t.rs::f" },\n'
        '    Capability { name: "g.h", surface: Surface::Http, holder: Holder::Server, status: Status::Retired, summary: "s", test: "t.rs::f" },\n'
        '];\n')
    VERSION = {"version": "0.18.0", "channel": "stable", "commit": "a" * 40,
               "api": {"min": 1, "max": 1, "deprecated": []}, "gq_languages": ["2"],
               "internal_schema": {"writes": 19, "serves": [14, 19]}, "capabilities": ["e.f", "c.d"]}

    def test_the_server_digest_covers_the_server_held_active_rows(self):
        row = manifest.generate(self.VERSION, self.SOURCE, "stable", "2026-12-20T00:00:00Z")
        self.assertEqual(row["capabilities"], ["a.b", "e.f"])
        self.assertEqual(row["cli_capabilities"], ["c.d", "e.f"])
        self.assertEqual(row["capabilities_digest"], manifest.capabilities_digest(["a.b", "e.f"]))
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
