#!/usr/bin/env python3
"""Each lint_tests.py rule fires on a seeded violation and passes clean trees."""
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from lint_tests import lint

CONFIG = '#![proptest_config(Config::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(32)))]'


def tree(**overrides):
    files = {
        "tests/vectors/codec.json": "{}",
        "src/codec.rs": 'const V: &str = include_str!("../tests/vectors/codec.json");\nproptest! {\n' + CONFIG + "\n}\n",
        "tests/clients/listing.ts": "new ListObjectsV2Command({})\n",
        "tests/clients/vectors.ts": "export const vectors = (name: string) => name;\n",
        "tests/clients/codec.test.ts": 'import { vectors } from "./vectors";\nvectors<{a:string[]}>("codec");\n',
        "tests/clients/integration.ts": 'import { committedKeys } from "./listing";\n',
        "tests/clients/run-benchmark.ts": "",
        "package.json": json.dumps({"scripts": {"test:integration": "bun tests/clients/integration.ts"}}),
        "scripts/cleanroom/oracle.sh": '[ ${#suites[@]} -gt 0 ] || suites=(integration)\n',
    }
    files.update(overrides)
    directory = tempfile.TemporaryDirectory()
    root = Path(directory.name)
    for name, text in files.items():
        if text is None:
            continue
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text, encoding="utf-8")
    return directory, root


class Rules(unittest.TestCase):
    def errors(self, **overrides):
        directory, root = tree(**overrides)
        with directory:
            return "\n".join(lint(root))

    def test_clean_tree_passes(self):
        self.assertEqual(self.errors(), "")

    def test_vectors(self):
        self.assertIn("no Rust test reads it", self.errors(**{"src/codec.rs": "fn main() {}\n"}))
        self.assertIn("no TypeScript test reads it", self.errors(**{"tests/clients/codec.test.ts": ""}))

    def test_listing(self):
        found = self.errors(**{"tests/clients/integration.ts": "await s3.send(new ListObjectsV2Command({}));\n"})
        self.assertIn("integration.ts:1: LIST outside listing.ts", found)
        self.assertIn("LIST outside", self.errors(**{"tests/clients/run-benchmark.ts": "paginateListObjectsV2({})\n"}))

    def test_evidence(self):
        spec = "module a {\n  val x = 1 // one\n}\n"
        found = json.dumps({"a": {"spec": hashlib.sha256(b"module a { val x = 1 }").hexdigest()[:16]}})
        self.assertEqual(self.errors(**{"specs/a.qnt": spec, "specs/evidence.json": found}), "")
        changed = self.errors(**{"specs/a.qnt": spec.replace("= 1", "= 2"), "specs/evidence.json": found})
        self.assertIn("a has changed since", changed)

    def test_mutants(self):
        def found(old="fn main", test="keeps_order", label="recovers"):
            mutants = [{"name": "a", "edits": [["src/main.rs", old, ""]], "cargo": ["test", "--lib", f"x::{test}"]},
                       {"name": "b", "edits": [], "scenarios": ["integration", label]}]
            return self.errors(**{
                "src/main.rs": "fn main() {}\nfn keeps_order() {}\n",
                "tests/clients/integration.ts": 'import { committedKeys } from "./listing";\nscenario("it recovers");\nscenario(`it ${does} well`);\n',
                "tests/mutants.json": json.dumps(mutants)})

        self.assertEqual(found(), "")
        self.assertEqual(found(label="it does well"), "")
        self.assertIn("a: an edit matches src/main.rs 0 times", found(old="fn start"))
        self.assertIn("a: an edit matches src/main.rs 2 times", found(old="fn "))
        self.assertIn("no Rust test is named gone", found(test="gone"))
        self.assertIn("no scenario 'halts'", found(label="halts"))

    def test_proptest(self):
        weak = "proptest! {\n#![proptest_config(Config::with_cases(8))]\n}\n"
        self.assertIn("ignores PROPTEST_CASES", self.errors(**{"tests/prop.rs": weak}))
        fields = "proptest! {\n#![proptest_config(ProptestConfig { cases: 8, ..ProptestConfig::default() })]\n}\n"
        self.assertIn("ignores PROPTEST_CASES", self.errors(**{"tests/prop.rs": fields}))
        self.assertEqual(self.errors(**{"tests/prop.rs": "proptest! { fn p(x in 0..1u8) {} }\n"}), "")

    def test_suites(self):
        extra = {"tests/clients/other-integration.ts": ""}
        found = self.errors(**extra)
        self.assertIn("test:integration misses other-integration.ts", found)
        self.assertIn("oracle.sh default suites misses other-integration.ts", found)
        self.assertIn("unclassified entry point", self.errors(**{"tests/clients/tool.ts": ""}))
        listed = json.dumps({"scripts": {"test:integration": "bun tests/clients/integration.ts",
                                         "tool": "bun tests/clients/tool.ts"}})
        self.assertEqual(self.errors(**{"tests/clients/tool.ts": "", "package.json": listed}), "")


if __name__ == "__main__":
    unittest.main()
