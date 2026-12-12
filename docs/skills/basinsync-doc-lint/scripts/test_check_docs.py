#!/usr/bin/env python3
"""Each docs rule fires on a seeded violation and stays quiet on clean text."""
import subprocess
import sys
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path

from check_docs import lint

SCRIPTS = Path(__file__).resolve().parent
GLOSSARY = "[term]: <glossary/term.md>\n\n# Page\n\nA *term's*[~][term] use.\n"
KEYS = "# Keys\n\n| Object | Key |\n| --- | --- |\n| Order | `kernelspace/basin/analogue/${lex(~lowest)}/v0` |\n"


@contextmanager
def trees(public, overlay=None):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        made = []
        for name, files in (("docs", public), (".docs", overlay)):
            if files is None:
                continue
            base = root / name
            for path, text in {"glossary/term.md": "# Term\n", "object-keys.md": KEYS, **files}.items() \
                    if name == "docs" else files.items():
                (base / path).parent.mkdir(parents=True, exist_ok=True)
                (base / path).write_text(text, encoding="utf-8")
            made.append(base)
        yield made


def errors(public, overlay=None):
    with trees(public, overlay) as made:
        return "\n".join(lint(*made)["errors"])


class Rules(unittest.TestCase):
    def assertFires(self, text, message, name="page.md", overlay=None):
        self.assertIn(message, errors({name: text}, overlay))

    def test_clean_page_passes(self):
        self.assertEqual(errors({"page.md": GLOSSARY}), "")

    def test_definitions(self):
        self.assertFires("# Page\n\nA *term*[~][term].\n", "has no definition")
        self.assertFires("[term]: <glossary/term.md>\n\n# Page\n", "is never used")
        self.assertFires("[b]: <glossary/term.md>\n[a]: <glossary/term.md>\n\n*a*[~][a] *b*[~][b]\n", "not sorted")
        self.assertFires("[term]: glossary/term.md\n\n*term*[~][term]\n", "angle brackets")
        self.assertFires(GLOSSARY + "\n[late]: <glossary/term.md>\n", "outside the top block")
        self.assertFires("---\nprerequisites: []\n---\n" + GLOSSARY.replace("glossary/term.md", "glossary/none.md"),
                         "does not exist")

    def test_targets_and_labels(self):
        self.assertFires(GLOSSARY.replace("glossary/term.md", "glossary/Term.md"), "casing included")
        self.assertFires("[other]: <glossary/term.md>\n\n*x*[~][other]\n", "should be labelled [term]")
        tutorial = {"diy/0zg0/261001-root/README.md": "# Root\n"}
        self.assertIn("should be labelled [diy/0zg0/261001-root]", errors(
            {**tutorial, "page.md": "[root]: <diy/0zg0/261001-root/README.md>\n\n*root*[~][root]\n"}))
        twins = {"a/SKILL.md": "# A\n", "b/SKILL.md": "# B\n"}
        self.assertEqual(errors({**twins, "page.md": "[a/SKILL]: <a/SKILL.md>\n[b/SKILL]: <b/SKILL.md>\n\n*a*[~][a/SKILL] *b*[~][b/SKILL]\n"}), "")
        self.assertIn("should be labelled [b/SKILL]", errors(
            {**twins, "page.md": "[SKILL]: <b/SKILL.md>\n[a/SKILL]: <a/SKILL.md>\n\n*a*[~][a/SKILL] *b*[~][SKILL]\n"}))
        self.assertIn("should be labelled [SKILL]", errors(
            {**twins, "page.md": "[a/SKILL]: <a/SKILL.md>\n\n*a*[~][a/SKILL]\n"}))
        self.assertIn("leaves the allowed trees", errors(
            {"page.md": "[notes]: <../.docs/notes.md>\n\n*notes*[~][notes]\n"}, {"notes.md": "# Notes\n"}))
        self.assertEqual(errors({"page.md": GLOSSARY}, {"notes.md": "[term]: <../docs/glossary/term.md>\n\n*term*[~][term]\n"}), "")

    def test_link_forms(self):
        self.assertFires(GLOSSARY + "See [here](glossary/term.md).\n", "inline link")
        self.assertFires(GLOSSARY + "See [a term][term].\n", "[keyphrase][label] link")
        self.assertFires(GLOSSARY + "See https://example.com.\n", "URL in prose")
        self.assertFires(GLOSSARY.replace("*term's*[~][term]", "term[~][term]"), "emphasized keyphrase")
        self.assertFires(GLOSSARY.replace("*term's*[~][term]", "*term*[~][term]'s"), "fragment after")
        self.assertFires(GLOSSARY.replace("*term's*[~][term]", "sub*term*[~][term]"), "fragment before")
        self.assertEqual(errors({"page.md": GLOSSARY + "\n```\n[x](y) https://z\n```\n`[a][b]`\n"}), "")

    def test_retired_terms(self):
        self.assertFires(GLOSSARY + "An empty sentinel.\n", "retired term")
        self.assertEqual(errors({"diy/0zg0/261001-root/benchmark/b.md": "# B\n\nOld retry margins.\n"}), "")
        self.assertEqual(errors({"page.md": GLOSSARY + "`sentinel`\n"}), "")
        self.assertEqual(errors({"page.md": GLOSSARY}, {"notes.md": "# Notes\n\nSentinels were removed.\n"}), "")

    def test_key_patterns(self):
        page = ("[object-keys]: <object-keys.md>\n[term]: <glossary/term.md>\n\n*term*[~][term], *keys*[~][object-keys]: ")
        self.assertEqual(errors({"page.md": page + "seek after `kernelspace/basin/analogue/${lex(~c)}/`.\n"}), "")
        self.assertFires(page + "write `kernelspace/basin/elsewhere/${x}`.\n", "not a prefix of a layout")
        self.assertFires(GLOSSARY + "Seek after `kernelspace/basin/analogue/${lex(~c)}/`.\n",
                         "without linking to object-keys.md")

    def test_cli(self):
        with trees({"page.md": GLOSSARY + "See [x](y).\n"}) as made:
            run = subprocess.run([sys.executable, str(SCRIPTS / "check_docs.py"), *map(str, made)],
                                 capture_output=True, text=True)
        self.assertEqual(run.returncode, 1)
        self.assertIn("inline link", run.stderr)


if __name__ == "__main__":
    unittest.main()
