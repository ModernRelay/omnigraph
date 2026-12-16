#!/usr/bin/env python3
"""Reference resolution in check-docs.py, against the repository itself."""

import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("check_docs", ROOT / "scripts/check-docs.py")
docs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(docs)

FILE = "crates/omnigraph/src/exec/merge.rs"
ITEM = "MergeValidationBudget"


class References(unittest.TestCase):
    def test_a_path_and_its_item_resolve(self):
        for raw in (FILE, f"{FILE}::{ITEM}", "crates/omnigraph-catalog", "scripts/check-docs.py", ".github/workflows/ci.yml"):
            self.assertIsNone(docs.reference_error(raw), raw)

    def test_a_crate_resolves_an_item_of_any_of_its_files(self):
        self.assertIsNone(docs.reference_error(f"crates/omnigraph::{ITEM}"))

    def test_a_missing_path_is_refused(self):
        self.assertIn("does not exist", docs.reference_error("crates/omnigraph/src/exec/no_such_file.rs"))

    def test_an_undefined_item_is_refused(self):
        self.assertIn("defines no item", docs.reference_error(f"{FILE}::NoSuchItem"))
        # A use of the name is not its definition.
        self.assertIn("defines no item", docs.reference_error(f"{FILE}::Result"))

    def test_an_item_outside_rust_source_is_refused(self):
        self.assertIn("only in Rust source", docs.reference_error("scripts/check-docs.py::main"))

    def test_other_backticked_text_is_not_a_reference(self):
        for raw in ("/mutate", "./graph.omni", "tools/list", "a/b", "crates/*/src", "docs/releases/v<version>.md", "Omnigraph::open", "cargo test -p crates/x"):
            self.assertIsNone(docs.split_reference(raw), raw)

    def test_tests_are_told_from_code(self):
        for raw in ("crates/omnigraph/tests/failpoints.rs", "crates/omnigraph/src/db/upgrade/tests.rs", "crates/omnigraph-gqt/cases/x.gqt", f"{FILE}::tests::name"):
            self.assertTrue(docs.is_test_reference(raw), raw)
        self.assertFalse(docs.is_test_reference(f"{FILE}::{ITEM}"))


if __name__ == "__main__":
    unittest.main()
